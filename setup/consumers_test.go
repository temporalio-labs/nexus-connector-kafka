package setup

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

func TestParseConsumers_DefaultsAndOverrides(t *testing.T) {
	consumers, err := ParseConsumers([]byte(`{
		"defaults": {"deadLetterTopic": "dlq", "operationTimeout": "2h", "service": "KafkaMessageReceiver", "operation": "receive"},
		"consumers": [
			{"topic": "orders", "endpoint": "orders-receiver", "group": "orders-reader"},
			{"topic": "customers", "endpoint": "c", "operationTimeout": "3h", "group": "mine", "service": "Mine"}
		]}`))
	require.NoError(t, err)
	require.Len(t, consumers, 2)

	orders := consumers[0]
	require.Equal(t, "orders", orders.Topic)
	require.Equal(t, "orders-reader", orders.Group, "used as is")
	require.Equal(t, "dlq", orders.DeadLetterTopic, "from defaults")
	require.Equal(t, "KafkaMessageReceiver", orders.Service, "from defaults")
	require.Equal(t, "receive", orders.Operation, "from defaults")
	require.Equal(t, kafka.StartFromOldest, orders.StartFrom)
	require.Equal(t, 2*time.Hour, orders.OperationTimeout, "from defaults")
	require.Equal(t, FromDefaults, orders.Origin["operationTimeout"])
	require.Equal(t, FromConsumer, orders.Origin["topic"])
	require.Equal(t, FromDefaults, orders.Origin["service"])
	require.Equal(t, FromDefaults, orders.Origin["operation"])
	require.NotContains(t, orders.Origin, "startFrom", "built in")

	customers := consumers[1]
	require.Equal(t, 3*time.Hour, customers.OperationTimeout, "the consumer wins")
	require.Equal(t, FromConsumer, customers.Origin["operationTimeout"])
	require.Equal(t, "mine", customers.Group, "used as is")
	require.Equal(t, "Mine", customers.Service, "the consumer wins")
	require.Equal(t, "receive", customers.Operation, "from defaults")
}

// byteValues is false unless set; a consumer's value wins over defaults; anything but a boolean
// is an error.
func TestParseConsumers_ByteValues(t *testing.T) {
	consumers, err := ParseConsumers([]byte(`{
		"defaults": {"service": "S", "operation": "op", "deleteDeadLetters": true},
		"consumers": [{"topic": "a", "endpoint": "e", "group": "g1"}, {"topic": "b", "endpoint": "e", "group": "g2", "byteValues": true}]}`))
	require.NoError(t, err)
	require.False(t, consumers[0].ByteValues, "built in")
	require.NotContains(t, consumers[0].Origin, "byteValues")
	require.True(t, consumers[1].ByteValues)
	require.Equal(t, FromConsumer, consumers[1].Origin["byteValues"])

	consumers, err = ParseConsumers([]byte(`{
		"defaults": {"service": "S", "operation": "op", "deleteDeadLetters": true, "byteValues": true},
		"consumers": [{"topic": "a", "endpoint": "e", "group": "g1"}, {"topic": "b", "endpoint": "e", "group": "g2", "byteValues": false}]}`))
	require.NoError(t, err)
	require.True(t, consumers[0].ByteValues, "from defaults")
	require.Equal(t, FromDefaults, consumers[0].Origin["byteValues"])
	require.False(t, consumers[1].ByteValues, "the consumer wins")

	_, err = ParseConsumers([]byte(`{"defaults": {"byteValues": "yes"},
		"consumers": [{"topic": "a", "endpoint": "e", "group": "g1", "service": "S", "operation": "op", "deleteDeadLetters": true, "byteValues": 1}]}`))
	require.EqualError(t, err, "defaults.byteValues must be true or false\nconsumers[0] (a): byteValues must be true or false")
}

// An empty string in a consumer clears a default.
func TestParseConsumers_SyntaxErrorHasLineAndColumn(t *testing.T) {
	_, err := ParseConsumers([]byte("{\n  \"consumers\": [\n    {\"topic\": \"t\",}\n  ]\n}"))
	require.EqualError(t, err, "the consumers aren't valid JSON: line 3, column 19: invalid character '}' looking for beginning of object key string")

	_, err = ParseConsumers([]byte(`["not", "an", "object"]`))
	require.EqualError(t, err, "the consumers must be a JSON object with defaults and consumers")
}

// A config written before routes were renamed consumers says what to rename.
func TestParseConsumers_RoutesIsNowConsumers(t *testing.T) {
	_, err := ParseConsumers([]byte(`{"routes": []}`))
	require.ErrorContains(t, err, `unknown key "routes": it is now "consumers"; rename it`)
}

// Strict parsing: an unknown key, at the top, in defaults or in a consumer, is an error; so is
// endpoint, topic or group in defaults, and a value of the wrong type. Every problem at once.
func TestParseConsumers_Strict(t *testing.T) {
	_, err := ParseConsumers([]byte(`{
		"version": 1,
		"defaults": {"endpoint": "e", "operationtimeout": "1h", "operationTimeout": 5},
		"consumers": [{"topic": "t", "endpoint": "e", "deleteDeadLetters": "yes", "groupPrefix": "x", "operationTimeout": 5}]}`))
	require.EqualError(t, err, `unknown key "version": only defaults and consumers are allowed`+"\n"+
		`defaults: unknown key "endpoint": set it on each consumer`+"\n"+
		`defaults.operationTimeout must be a duration as a string, such as "500ms" or "1h"`+"\n"+
		`defaults: unknown key "operationtimeout"`+"\n"+
		`consumers[0] (t): deleteDeadLetters must be true or false`+"\n"+
		`consumers[0] (t): unknown key "groupPrefix"`+"\n"+
		`consumers[0] (t): operationTimeout must be a duration as a string, such as "500ms" or "1h"`+"\n"+
		`consumers[0] (t): set group: the Kafka consumer group it joins`+"\n"+
		`consumers[0] (t): set service: the Nexus service the receiver serves, on the consumer or in defaults`+"\n"+
		`consumers[0] (t): set operation: the operation started for each message, on the consumer or in defaults`)
}

// A field that doesn't parse doesn't hide the rules' problems, which are reported with it; the
// rules don't report that field again.
func TestParseConsumers_FieldErrorsDontHideRules(t *testing.T) {
	_, err := ParseConsumers([]byte(`{
		"defaults": {"service": 5, "operation": "op", "deleteDeadLetters": true},
		"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "startFrom": "latest"}, {"topic": "t", "endpoint": "e", "group": "g", "service": "S"}]}`))
	require.EqualError(t, err, `defaults.service must be a string`+"\n"+
		`consumers[0] (t): startFrom must be "oldest" or "newest", not "latest"`+"\n"+
		`consumers[1] (t): the topic is in consumers[0] (t) too: each topic goes in one consumer`+"\n"+
		`consumers[1] (t): the consumer group "g" is consumers[0] (t)'s too: each consumer needs its own group`)
}

// A key set twice in one object is an error, rather than the last one winning silently.
func TestParseConsumers_DuplicateKeys(t *testing.T) {
	_, err := ParseConsumers([]byte(`{
		"defaults": {"service": "S", "operation": "op", "deleteDeadLetters": true, "service": "T"},
		"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "endpoint": "f"}],
		"consumers": [{"topic": "u", "endpoint": "e", "group": "g"}]}`))
	require.EqualError(t, err, `defaults.service is set twice: each key goes in once`+"\n"+
		`consumers[0].endpoint is set twice: each key goes in once`+"\n"+
		`consumers is set twice: each key goes in once`)

	_, err = ParseConsumers([]byte(`{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true},
		{"topic": "u", "endpoint": "e", "group": "h", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`))
	require.NoError(t, err, "the same key in two objects is fine")
}

// The batching, ordering and rate-limit settings are gone: a consumer that still sets them fails, in defaults or
// on a consumer, rather than being silently ignored.
func TestParseConsumers_RemovedSettingsAreUnknown(t *testing.T) {
	_, err := ParseConsumers([]byte(`{
		"defaults": {"service": "S", "operation": "op", "deleteDeadLetters": true, "batchSize": 10, "ordering": "none"},
		"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "batchTimeLimit": "1s", "maxInputBytes": 1000, "ordering": "partition", "maxMessagesPerMinute": 60}]}`))
	require.EqualError(t, err, `defaults: unknown key "batchSize"`+"\n"+
		`defaults: unknown key "ordering"`+"\n"+
		`consumers[0] (t): unknown key "batchTimeLimit"`+"\n"+
		`consumers[0] (t): unknown key "maxInputBytes"`+"\n"+
		`consumers[0] (t): unknown key "maxMessagesPerMinute"`+"\n"+
		`consumers[0] (t): unknown key "ordering"`)
}

func TestParseConsumers_Rules(t *testing.T) {
	for _, tc := range []struct {
		name, json, want string
	}{
		{"no consumers", `{"consumers": []}`, "consumers is empty: list at least one consumer, with its topic and endpoint"},
		{"no consumers key", `{}`, "consumers is empty: list at least one consumer, with its topic and endpoint"},
		{"topic and endpoint", `{"consumers": [{"group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`,
			"consumers[0]: set topic: the topic to stream\nconsumers[0]: set endpoint: the Nexus endpoint to deliver to"},
		{"bad topic name", `{"consumers": [{"topic": "a b", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`,
			`consumers[0] (a b): topic name "a b" has characters Kafka doesn't allow: use letters, digits, '.', '_' and '-'`},
		{"neither dead letters", `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op"}]}`,
			"consumers[0] (t): set deadLetterTopic, the topic undeliverable messages go to, or deleteDeadLetters to true to delete them instead"},
		{"both dead letters", `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deadLetterTopic": "d", "deleteDeadLetters": true}]}`,
			"consumers[0] (t): set deadLetterTopic or deleteDeadLetters, not both: undeliverable messages either go to that topic or are deleted"},
		{"topic twice", `{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "consumers": [{"topic": "t", "endpoint": "a", "group": "g1"}, {"topic": "t", "endpoint": "b", "group": "g2"}]}`,
			"consumers[1] (t): the topic is in consumers[0] (t) too: each topic goes in one consumer"},
		{"same group", `{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "consumers": [{"topic": "a", "endpoint": "e", "group": "g"}, {"topic": "b", "endpoint": "e", "group": "g"}]}`,
			`consumers[1] (b): the consumer group "g" is consumers[0] (a)'s too: each consumer needs its own group`},
		{"no group", `{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "consumers": [{"topic": "a", "endpoint": "e"}, {"topic": "b", "endpoint": "e"}]}`,
			"consumers[0] (a): set group: the Kafka consumer group it joins\nconsumers[1] (b): set group: the Kafka consumer group it joins"},
		{"group in defaults", `{"defaults": {"group": "g", "deleteDeadLetters": true, "service": "S", "operation": "op"}, "consumers": [{"topic": "a", "endpoint": "e"}]}`,
			`defaults: unknown key "group": set it on each consumer`},
		{"no service", `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "operation": "op", "deleteDeadLetters": true}]}`,
			"consumers[0] (t): set service: the Nexus service the receiver serves, on the consumer or in defaults"},
		{"no operation", `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "deleteDeadLetters": true}]}`,
			"consumers[0] (t): set operation: the operation started for each message, on the consumer or in defaults"},
		{"dead letters to a source", `{"defaults": {"deadLetterTopic": "b", "service": "S", "operation": "op"}, "consumers": [{"topic": "a", "endpoint": "e", "group": "ga"}, {"topic": "b", "endpoint": "e", "group": "gb", "deadLetterTopic": "x"}]}`,
			`consumers[0] (a): deadLetterTopic "b" is the topic consumers[1] (b) streams: dead letters must go to a topic no consumer reads`},
		{"dead letters to itself", `{"consumers": [{"topic": "a", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deadLetterTopic": "a"}]}`,
			`consumers[0] (a): deadLetterTopic "a" is the topic consumers[0] (a) streams: dead letters must go to a topic no consumer reads`},
		{"operation timeout", `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true, "operationTimeout": "0s"}]}`,
			"consumers[0] (t): operationTimeout must be at least 1s, not 0s: an operation that times out before its receiver can start work loses the message"},
		{"operation timeout too short", `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true, "operationTimeout": "1ns"}]}`,
			"consumers[0] (t): operationTimeout must be at least 1s, not 1ns: an operation that times out before its receiver can start work loses the message"},
		{"startFrom", `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true, "startFrom": "latest"}]}`,
			`consumers[0] (t): startFrom must be "oldest" or "newest", not "latest"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseConsumers([]byte(tc.json))
			require.EqualError(t, err, tc.want)
		})
	}
}

// A topic starting with _ is allowed; Kafka's internal topics are refused at startup instead.
func TestParseConsumers_UnderscoreTopic(t *testing.T) {
	consumers, err := ParseConsumers([]byte(`{"consumers": [{"topic": "_private", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`))
	require.NoError(t, err)
	require.Equal(t, "_private", consumers[0].Topic)
}

// The example parses, its defaults list every field that can have a default, its first consumer only
// topic, endpoint and group, and its second every consumer field but deadLetterTopic.
func TestConsumersExample(t *testing.T) {
	consumers, err := ParseConsumers([]byte(ConsumersExample))
	require.NoError(t, err)
	require.Len(t, consumers, 2)

	var ex struct {
		Defaults  map[string]json.RawMessage
		Consumers []map[string]json.RawMessage
	}
	require.NoError(t, json.Unmarshal([]byte(ConsumersExample), &ex))
	var all, defaultable []string
	for _, f := range ConsumerFields {
		all = append(all, f.Name)
		if !f.ConsumerOnly {
			defaultable = append(defaultable, f.Name)
		}
	}
	require.ElementsMatch(t, defaultable, slices.Collect(maps.Keys(ex.Defaults)))
	require.ElementsMatch(t, []string{"topic", "endpoint", "group"}, slices.Collect(maps.Keys(ex.Consumers[0])))
	require.ElementsMatch(t, slices.DeleteFunc(all, func(n string) bool { return n == "deadLetterTopic" }),
		slices.Collect(maps.Keys(ex.Consumers[1])), "every field but deadLetterTopic: it deletes dead letters")

	// The defaults section names the contract's service and operation, which have no built-in
	// default, and shows the built-in defaults of every other field.
	require.Equal(t, kafkaapi.KafkaMessageReceiver.ServiceName, consumers[0].Service)
	require.Equal(t, kafkaapi.KafkaMessageReceiver.Receive.Name(), consumers[0].Operation)
	builtInConsumer, err := ParseConsumers([]byte(`{"consumers": [{"topic": "x", "endpoint": "y", "group": "z", ` +
		`"service": "KafkaMessageReceiver", "operation": "receive", "deadLetterTopic": "dead-letters"}]}`))
	require.NoError(t, err)
	got, want := consumers[0], builtInConsumer[0]
	got.Topic, got.Endpoint, got.Group, got.Origin = want.Topic, want.Endpoint, want.Group, want.Origin
	require.Equal(t, want, got)
}

func TestLoadConsumers(t *testing.T) {
	const valid = `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`

	_, _, err := LoadConsumers(settings.Map{})
	require.EqualError(t, err, "set INBOUND_CONFIG to the consumers, as JSON, or INBOUND_CONFIG_FILE to a file holding them")

	path := filepath.Join(t.TempDir(), "consumers.json")
	require.NoError(t, os.WriteFile(path, []byte(valid), 0o600))
	_, _, err = LoadConsumers(settings.Map{"INBOUND_CONFIG": valid, "INBOUND_CONFIG_FILE": path})
	require.EqualError(t, err, "set INBOUND_CONFIG or INBOUND_CONFIG_FILE, not both")

	consumers, source, err := LoadConsumers(settings.Map{"INBOUND_CONFIG": valid})
	require.NoError(t, err)
	require.Equal(t, "INBOUND_CONFIG", source)
	require.Equal(t, "t", consumers[0].Topic)

	consumers, source, err = LoadConsumers(settings.Map{"INBOUND_CONFIG_FILE": path})
	require.NoError(t, err)
	require.Equal(t, "INBOUND_CONFIG_FILE ("+path+")", source)
	require.Equal(t, "t", consumers[0].Topic)

	_, _, err = LoadConsumers(settings.Map{"INBOUND_CONFIG_FILE": filepath.Join(t.TempDir(), "missing.json")})
	require.ErrorContains(t, err, "INBOUND_CONFIG_FILE: read the consumers:")

	// The program's Load runs the same checks, so the setup page's Test shows consumer errors.
	_, err = Inbound.Load(settings.Map{"KAFKA_BROKERS": "b:9092", "INBOUND_CONFIG": `{"consumers": [{"topic": "t"}]}`})
	require.ErrorContains(t, err, "consumers[0] (t): set endpoint")
}

// Group, service and operation have no default: they say where messages go and who shares the
// topic's partitions, so a consumer missing one is refused, each named, never guessed. Service and
// operation in defaults satisfy every consumer.
func TestParseConsumers_ReceiverAndGroupRequired(t *testing.T) {
	_, err := ParseConsumers([]byte(`{"defaults": {"deleteDeadLetters": true}, "consumers": [{"topic": "t", "endpoint": "e"}]}`))
	require.EqualError(t, err, "consumers[0] (t): set group: the Kafka consumer group it joins\n"+
		"consumers[0] (t): set service: the Nexus service the receiver serves, on the consumer or in defaults\n"+
		"consumers[0] (t): set operation: the operation started for each message, on the consumer or in defaults")

	consumers, err := ParseConsumers([]byte(`{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "consumers": [
		{"topic": "a", "endpoint": "e", "group": "ga"},
		{"topic": "b", "endpoint": "e", "group": "gb"}]}`))
	require.NoError(t, err)
	for _, r := range consumers {
		require.Equal(t, "S", r.Service, r.Topic)
		require.Equal(t, "op", r.Operation, r.Topic)
	}
}

// "" is the same as leaving a field out: the consumer takes the value from defaults, not the built-in.
func TestParseConsumers_EmptyIsUnset(t *testing.T) {
	consumers, err := ParseConsumers([]byte(`{
		"defaults": {"service": "MyReceiver", "operation": "op", "operationTimeout": "2s", "deadLetterTopic": "dlq", "startFrom": ""},
		"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "", "operationTimeout": "", "deadLetterTopic": ""}]}`))
	require.NoError(t, err)
	r := consumers[0]
	require.Equal(t, "MyReceiver", r.Service)
	require.Equal(t, 2*time.Second, r.OperationTimeout)
	require.Equal(t, "dlq", r.DeadLetterTopic)
	require.Equal(t, kafka.StartFromOldest, r.StartFrom, "\"\" in defaults: the built-in")
}

// A consumer picks dead-lettering or deleting whatever defaults says; both on one consumer is an error.
func TestParseConsumers_ConsumerOverridesDeadLetters(t *testing.T) {
	consumers, err := ParseConsumers([]byte(`{"defaults": {"deadLetterTopic": "dlq", "service": "S", "operation": "op"}, "consumers": [
		{"topic": "a", "endpoint": "e", "group": "g", "deleteDeadLetters": true}]}`))
	require.NoError(t, err)
	require.Empty(t, consumers[0].DeadLetterTopic)
	require.True(t, consumers[0].DeleteDeadLetters)

	consumers, err = ParseConsumers([]byte(`{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "consumers": [
		{"topic": "a", "endpoint": "e", "group": "g", "deadLetterTopic": "dlq"}]}`))
	require.NoError(t, err)
	require.Equal(t, "dlq", consumers[0].DeadLetterTopic)
	require.False(t, consumers[0].DeleteDeadLetters)

	_, err = ParseConsumers([]byte(`{"defaults": {"deadLetterTopic": "dlq", "deleteDeadLetters": true}, "consumers": [
		{"topic": "a", "endpoint": "e"}]}`))
	require.ErrorContains(t, err, "not both")
}

// null is the same as "" and as leaving a field out, on every kind of field.
func TestParseConsumers_NullIsUnset(t *testing.T) {
	consumers, err := ParseConsumers([]byte(`{
		"defaults": {"service": "MyReceiver", "operation": "op", "operationTimeout": "7m", "deleteDeadLetters": true, "startFrom": null},
		"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": null, "operationTimeout": null, "deadLetterTopic": null, "deleteDeadLetters": null}]}`))
	require.NoError(t, err)
	r := consumers[0]
	require.Equal(t, "MyReceiver", r.Service)
	require.Equal(t, 7*time.Minute, r.OperationTimeout)
	require.True(t, r.DeleteDeadLetters, "null doesn't override defaults' true")
	require.Empty(t, r.DeadLetterTopic)
	require.Equal(t, kafka.StartFromOldest, r.StartFrom)
}

// A blank endpoint, group, service or operation is refused when the consumers are read, not when the
// endpoint is looked up.
func TestParseConsumers_BlankEndpointAndGroup(t *testing.T) {
	_, err := ParseConsumers([]byte(`{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "consumers": [
		{"topic": "a", "endpoint": "  ", "group": "ga"},
		{"topic": "b", "endpoint": "e", "group": " "},
		{"topic": "c", "endpoint": "e", "group": "gc", "service": " ", "operation": "\t"}]}`))
	require.EqualError(t, err, "consumers[0] (a): endpoint is blank: set the Nexus endpoint to deliver to\n"+
		"consumers[1] (b): group is blank: set the Kafka consumer group it joins\n"+
		"consumers[2] (c): service is blank: set the Nexus service the receiver serves, on the consumer or in defaults\n"+
		"consumers[2] (c): operation is blank: set the operation started for each message, on the consumer or in defaults")
}

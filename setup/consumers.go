package setup

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// This file is the Inbound Connector's consumers: the topics it streams, each with its endpoint and
// settings, as JSON in INBOUND_CONFIG or the file INBOUND_CONFIG_FILE names. ConsumerFields is the one
// list of fields: parsing, the docs table and the example all come from it.

// Consumer is one topic the Inbound Connector streams, with every setting resolved.
type Consumer struct {
	Topic             string
	Endpoint          string
	Group             string // the consumer group
	Service           string
	Operation         string
	StartFrom         kafka.StartFrom
	DeadLetterTopic   string // "" when DeleteDeadLetters
	DeleteDeadLetters bool
	ByteValues        bool
	OperationTimeout  time.Duration
	// Origin says where each field's value came from: FromConsumer or FromDefaults. A field not in it
	// has its built-in default.
	Origin map[string]Origin
}

// Input is what each of the consumer's operations takes, for the reports.
func (c Consumer) Input() string {
	if c.ByteValues {
		return `{"valueBytes": ...}, the message's value as bytes, base64 in JSON`
	}
	return `{"value": ...}, the message's value as a string`
}

// Origin is where a consumer's setting came from.
type Origin string

// Where a consumer's setting can come from besides the built-in default.
const (
	FromConsumer Origin = "consumer"
	FromDefaults Origin = "defaults"
)

// ConsumerField is one field of a consumer, in the JSON.
type ConsumerField struct {
	Name    string
	Help    string // Markdown, for the docs and the setup page
	Default string // for people: what applies when neither the consumer nor defaults sets it
	// ConsumerOnly fields are set on each consumer, never in defaults: topic, endpoint and group.
	// Required fields have no built-in default: the consumer or defaults must set them.
	ConsumerOnly bool
	// set parses raw, the field's JSON value, into r. An empty string means unset: the built-in
	// default.
	set func(r *Consumer, raw json.RawMessage) error
}

// builtIn is a consumer with every built-in default. Topic, endpoint, group, service and operation
// have none: they say where messages come from and go, so they are never guessed.
func builtIn() Consumer {
	return Consumer{
		StartFrom:        kafka.StartFromOldest,
		OperationTimeout: 24 * time.Hour,
	}
}

// ConsumerFields are every field of a consumer, in the order the docs and the example show them.
var ConsumerFields = []ConsumerField{
	{
		Name: "topic", ConsumerOnly: true, Default: "required",
		Help: "The topic to stream. Each topic is in one consumer only.",
		set:  text(func(r *Consumer, v string) { r.Topic = v }),
	},
	{
		Name: "endpoint", ConsumerOnly: true, Default: "required",
		Help: "The Nexus endpoint the consumer delivers messages to, one operation per message. It routes to the receiver you implement, " +
			"`KafkaMessageReceiver.receive`, whose input is the message's value and nothing else (see `byteValues`).",
		set: text(func(r *Consumer, v string) { r.Endpoint = v }),
	},
	{
		Name: "group", ConsumerOnly: true, Default: "required",
		Help: "The consumer group the consumer joins, used as is. Inbound Connectors with the same group share the topic's " +
			"partitions. Don't share it with any other consumer, or with an Inbound Connector in another environment; " +
			"no two consumers may use the same group.",
		set: text(func(r *Consumer, v string) { r.Group = v }),
	},
	{
		Name: "service", Default: "required",
		Help: "The Nexus service the receiver serves, such as `" + kafkaapi.KafkaMessageReceiver.ServiceName + "`, the contract's name. " +
			"Set it on the consumer or in `defaults`.",
		set: text(func(r *Consumer, v string) { r.Service = v }),
	},
	{
		Name: "operation", Default: "required",
		Help: "The operation started for each message, such as `" + kafkaapi.KafkaMessageReceiver.Receive.Name() + "`, the contract's name. Its input is the message's value (see `byteValues`); " +
			"its output is ignored. Set it on the consumer or in `defaults`.",
		set: text(func(r *Consumer, v string) { r.Operation = v }),
	},
	{
		Name: "startFrom", Default: "`oldest`",
		Help: "Where a partition starts when the consumer group has no committed offset for it, or its committed offset is no " +
			"longer in the partition (retention removed it, or the topic was created again; a warning says so): `oldest`, every message " +
			"still in the topic, or `newest`, only messages written from then on. `newest` is for the group's first start: once the " +
			"group has a committed offset on any partition of the topic, a partition with none (one added since) starts at `oldest`, " +
			"so nothing written to it is skipped. See " +
			"[How it works](how-it-works.md#where-reading-starts).",
		set: func(r *Consumer, raw json.RawMessage) error {
			v, err := str(raw)
			if err != nil {
				return err
			}
			switch s := kafka.StartFrom(v); s {
			case "":
				r.StartFrom = kafka.StartFromOldest
			case kafka.StartFromOldest, kafka.StartFromNewest:
				r.StartFrom = s
			default:
				return fmt.Errorf("must be %q or %q, not %q", kafka.StartFromOldest, kafka.StartFromNewest, v)
			}
			return nil
		},
	},
	{
		Name: "deadLetterTopic", Default: "none",
		Help: "An existing topic, not one any consumer streams, for messages that can't be delivered: one too large for an operation's input, or, unless `byteValues` is `true`, a value that isn't valid UTF-8. Set this or " +
			"`deleteDeadLetters`, not both. On a consumer, either one replaces the other from `defaults`.",
		set: text(func(r *Consumer, v string) { r.DeadLetterTopic = v }),
	},
	{
		Name: "deleteDeadLetters", Default: "`false`",
		Help: "`true` to log and skip messages that can't be delivered (too large, or a value that isn't valid UTF-8), instead of writing them to `deadLetterTopic`.",
		set:  boolean(func(r *Consumer, b bool) { r.DeleteDeadLetters = b }),
	},
	{
		Name: "byteValues", Default: "`false`",
		Help: "`true` to deliver each value as bytes, `{\"valueBytes\": ...}` (base64 in JSON), so any value can be delivered; " +
			"a null (tombstone) or empty value arrives as `\"\"`. `false` delivers it as text, `{\"value\": ...}`, " +
			"and sends a value that isn't valid UTF-8 to the dead-letter topic.",
		set: boolean(func(r *Consumer, b bool) { r.ByteValues = b }),
	},
	{
		Name: "operationTimeout", Default: "`\"24h\"`",
		Help: "How long each operation may take, such as `\"30m\"` or `\"24h\"`. At least `\"1s\"`.",
		set:  duration(func(r *Consumer, d time.Duration) { r.OperationTimeout = d }, 24*time.Hour),
	},
}

func str(raw json.RawMessage) (string, error) {
	var v string
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", errors.New("must be a string")
	}
	return v, nil
}

func text(set func(r *Consumer, v string)) func(*Consumer, json.RawMessage) error {
	return func(r *Consumer, raw json.RawMessage) error {
		v, err := str(raw)
		if err != nil {
			return err
		}
		set(r, v)
		return nil
	}
}

func boolean(set func(r *Consumer, b bool)) func(*Consumer, json.RawMessage) error {
	return func(r *Consumer, raw json.RawMessage) error {
		var b bool
		if err := json.Unmarshal(raw, &b); err != nil {
			return errors.New("must be true or false")
		}
		set(r, b)
		return nil
	}
}

func duration(set func(r *Consumer, d time.Duration), def time.Duration) func(*Consumer, json.RawMessage) error {
	return func(r *Consumer, raw json.RawMessage) error {
		v, err := str(raw)
		if err != nil {
			return errors.New(`must be a duration as a string, such as "500ms" or "1h"`)
		}
		if v == "" {
			set(r, def)
			return nil
		}
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return fmt.Errorf(`must be a duration such as "500ms" or "1h", not %q`, v)
		}
		set(r, d)
		return nil
	}
}

func field(name string) (ConsumerField, bool) {
	i := slices.IndexFunc(ConsumerFields, func(f ConsumerField) bool { return f.Name == name })
	if i < 0 {
		return ConsumerField{}, false
	}
	return ConsumerFields[i], true
}

// ParseConsumers parses and checks the JSON consumers in data, reporting every problem at once, and
// returns every consumer resolved: the consumer's own fields, then defaults, then built-in defaults.
func ParseConsumers(data []byte) ([]Consumer, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return nil, jsonError(data, err)
	}
	if top == nil {
		return nil, errors.New("the consumers must be a JSON object with defaults and consumers")
	}
	errs := DuplicateKeys(data)
	for _, k := range slices.Sorted(maps.Keys(top)) {
		switch {
		case k == "routes":
			errs = append(errs, errors.New(`unknown key "routes": it is now "consumers"; rename it`))
		case k != "defaults" && k != "consumers":
			errs = append(errs, fmt.Errorf("unknown key %q: only defaults and consumers are allowed", k))
		default: // defaults or consumers
		}
	}

	base := builtIn()
	base.Origin = map[string]Origin{}
	defaultsInvalid := map[string]bool{}
	if raw, ok := top["defaults"]; ok {
		errs = append(errs, applyDefaults(&base, raw, defaultsInvalid)...)
	}

	var raws []json.RawMessage
	if raw, ok := top["consumers"]; ok {
		if err := json.Unmarshal(raw, &raws); err != nil {
			errs = append(errs, errors.New("consumers must be a JSON array of consumers"))
		}
	}
	if len(raws) == 0 && len(errs) == 0 {
		errs = append(errs, errors.New("consumers is empty: list at least one consumer, with its topic and endpoint"))
	}
	consumers := make([]Consumer, len(raws))
	invalid := make([]map[string]bool, len(raws))
	for i, raw := range raws {
		invalid[i] = maps.Clone(defaultsInvalid)
		var consumerErrs []error
		consumers[i], consumerErrs = parseConsumer(i, base, raw, invalid[i])
		errs = append(errs, consumerErrs...)
	}
	// The rules run even when a field is invalid, so one run reports every problem; they skip what
	// is about an invalid field, which is reported already.
	if err := errors.Join(append(errs, consumerRules(consumers, invalid))...); err != nil {
		return nil, err
	}
	return consumers, nil
}

// applyDefaults sets the fields in raw, the defaults section, on base, and adds each field that
// didn't parse to invalid.
func applyDefaults(base *Consumer, raw json.RawMessage, invalid map[string]bool) []error {
	var errs []error
	var defaults map[string]json.RawMessage
	if err := json.Unmarshal(raw, &defaults); err != nil || defaults == nil {
		return []error{errors.New("defaults must be a JSON object")}
	}
	for _, k := range slices.Sorted(maps.Keys(defaults)) {
		f, ok := field(k)
		switch {
		case !ok:
			errs = append(errs, fmt.Errorf("defaults: unknown key %q", k))
		case f.ConsumerOnly:
			errs = append(errs, fmt.Errorf("defaults: unknown key %q: set it on each consumer", k))
			invalid[k] = true // reported once here, not again on each consumer that doesn't set it
		case isEmpty(defaults[k]):
			// "" or null is the same as leaving the field out
		default:
			if err := f.set(base, defaults[k]); err != nil {
				errs = append(errs, fmt.Errorf("defaults.%s %w", k, err))
				invalid[k] = true
				continue
			}
			base.Origin[k] = FromDefaults
		}
	}
	return errs
}

// parseConsumer is consumer i, raw, over base. It adds each field that didn't parse to invalid, and
// removes each the consumer sets validly over an invalid default.
func parseConsumer(i int, base Consumer, raw json.RawMessage, invalid map[string]bool) (Consumer, []error) {
	r := base
	r.Origin = maps.Clone(base.Origin)
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return r, []error{fmt.Errorf("consumers[%d] must be a JSON object", i)}
	}
	var fieldErrs []error
	for _, k := range slices.Sorted(maps.Keys(obj)) {
		f, ok := field(k)
		if !ok {
			fieldErrs = append(fieldErrs, fmt.Errorf("unknown key %q", k))
			continue
		}
		if isEmpty(obj[k]) {
			continue // "" or null is the same as leaving the field out
		}
		if err := f.set(&r, obj[k]); err != nil {
			fieldErrs = append(fieldErrs, fmt.Errorf("%s %w", k, err))
			invalid[k] = true
			continue // a field that didn't parse isn't set
		}
		delete(invalid, k)
		r.Origin[k] = FromConsumer
	}
	errs := make([]error, len(fieldErrs))
	for j, err := range fieldErrs {
		errs[j] = fmt.Errorf("%s: %w", consumerLabel(i, r.Topic), err)
	}
	overrideDeadLetters(&r)
	return r, errs
}

// isEmpty reports whether raw is the empty string or null, which count as leaving the field out.
func isEmpty(raw json.RawMessage) bool {
	v := string(bytes.TrimSpace(raw))
	return v == `""` || v == "null"
}

// overrideDeadLetters lets a consumer choose between deadLetterTopic and deleteDeadLetters whatever
// defaults says: the one the consumer sets wins over the other from defaults. Both on the consumer is
// still an error (checkConsumer).
func overrideDeadLetters(r *Consumer) {
	topicHere, deleteHere := r.Origin["deadLetterTopic"] == FromConsumer, r.Origin["deleteDeadLetters"] == FromConsumer
	switch {
	case deleteHere && !topicHere && r.DeleteDeadLetters:
		r.DeadLetterTopic = ""
	case topicHere && !deleteHere:
		r.DeleteDeadLetters = false
	default: // both or neither on the consumer: nothing to override
	}
}

func consumerLabel(i int, topic string) string {
	if topic == "" {
		return fmt.Sprintf("consumers[%d]", i)
	}
	return fmt.Sprintf("consumers[%d] (%s)", i, topic)
}

// consumerRules checks the resolved consumers, each alone and against each other. invalid, if not
// nil, has each consumer's fields that didn't parse, which it doesn't check again.
func consumerRules(consumers []Consumer, invalid []map[string]bool) error {
	var errs []error
	sources := map[string]int{} // each topic's first consumer
	for i, r := range consumers {
		if _, dup := sources[r.Topic]; r.Topic != "" && !dup {
			sources[r.Topic] = i
		}
	}
	groups := map[string]int{}
	for i, r := range consumers {
		var bad map[string]bool
		if invalid != nil {
			bad = invalid[i]
		}
		problems := checkConsumer(r, bad)
		if j, ok := sources[r.DeadLetterTopic]; ok && r.DeadLetterTopic != "" && !r.DeleteDeadLetters {
			problems = append(problems, fmt.Sprintf("deadLetterTopic %q is the topic %s streams: dead letters must go to a topic no consumer reads",
				r.DeadLetterTopic, consumerLabel(j, r.DeadLetterTopic)))
		}
		if j := sources[r.Topic]; r.Topic != "" && j != i {
			problems = append(problems, fmt.Sprintf("the topic is in %s too: each topic goes in one consumer", consumerLabel(j, r.Topic)))
		}
		if j, dup := groups[r.Group]; r.Group != "" && dup {
			problems = append(problems, fmt.Sprintf("the consumer group %q is %s's too: each consumer needs its own group", r.Group, consumerLabel(j, consumers[j].Topic)))
		} else {
			groups[r.Group] = i
		}
		for _, p := range problems {
			errs = append(errs, fmt.Errorf("%s: %s", consumerLabel(i, r.Topic), p))
		}
	}
	return errors.Join(errs...)
}

// checkConsumer is what is wrong with r on its own, besides the fields in invalid, which didn't
// parse.
func checkConsumer(r Consumer, invalid map[string]bool) []string {
	var problems []string
	switch {
	case invalid["topic"]:
	case r.Topic == "":
		problems = append(problems, "set topic: the topic to stream")
	default:
		if err := CheckTopicName(r.Topic); err != nil {
			problems = append(problems, err.Error())
		}
	}
	for _, f := range []struct{ name, value, what string }{
		{"endpoint", r.Endpoint, "the Nexus endpoint to deliver to"},
		{"group", r.Group, "the Kafka consumer group it joins"},
		{"service", r.Service, "the Nexus service the receiver serves, on the consumer or in defaults"},
		{"operation", r.Operation, "the operation started for each message, on the consumer or in defaults"},
	} {
		if !invalid[f.name] {
			problems = append(problems, required(f.name, f.value, f.what)...)
		}
	}
	switch {
	case invalid["deadLetterTopic"] || invalid["deleteDeadLetters"]:
	case r.DeadLetterTopic == "" && !r.DeleteDeadLetters:
		problems = append(problems, "set deadLetterTopic, the topic undeliverable messages go to, or deleteDeadLetters to true to delete them instead")
	case r.DeadLetterTopic != "" && r.DeleteDeadLetters:
		problems = append(problems, "set deadLetterTopic or deleteDeadLetters, not both: undeliverable messages either go to that topic or are deleted")
	case r.DeadLetterTopic != "":
		if err := CheckTopicName(r.DeadLetterTopic); err != nil {
			problems = append(problems, "deadLetterTopic: "+err.Error())
		}
	default: // deleteDeadLetters alone
	}
	if !invalid["operationTimeout"] && r.OperationTimeout < minOperationTimeout {
		problems = append(problems, fmt.Sprintf("operationTimeout must be at least %s, not %s: an operation that times out before its receiver "+
			"can start work loses the message", minOperationTimeout, r.OperationTimeout))
	}
	return problems
}

// minOperationTimeout is the least operationTimeout allowed. Less can only be a mistake, such as
// "1ns" or "5ms": it is shorter than the round trips to start the operation and the receiver's
// workflow, so every operation would time out and every message be lost.
const minOperationTimeout = time.Second

// DuplicateKeys is an error for each key set twice in one JSON object of data, which
// json.Unmarshal would let the last win silently. A syntax error is left to json.Unmarshal.
func DuplicateKeys(data []byte) []error {
	w := keyWalker{dec: json.NewDecoder(bytes.NewReader(data))}
	if w.value("") != nil {
		return nil
	}
	return w.errs
}

// keyWalker walks a JSON document's tokens, collecting duplicate keys.
type keyWalker struct {
	dec  *json.Decoder
	errs []error
}

// value walks one value, at path.
func (w *keyWalker) value(path string) error {
	tok, err := w.dec.Token()
	if err != nil {
		return err
	}
	switch tok {
	case json.Delim('{'):
		err = w.object(path)
	case json.Delim('['):
		for i := 0; w.dec.More() && err == nil; i++ {
			err = w.value(fmt.Sprintf("%s[%d]", path, i))
		}
	default: // a scalar
		return nil
	}
	if err != nil {
		return err
	}
	_, err = w.dec.Token() // the closing } or ]
	return err
}

// object walks an object's keys and values, after its {.
func (w *keyWalker) object(path string) error {
	seen := map[string]bool{}
	for w.dec.More() {
		tok, err := w.dec.Token()
		if err != nil {
			return err
		}
		k := fmt.Sprint(tok) // a key is always a string
		p := k
		if path != "" {
			p = path + "." + k
		}
		if seen[k] {
			w.errs = append(w.errs, fmt.Errorf("%s is set twice: each key goes in once", p))
		}
		seen[k] = true
		if err := w.value(p); err != nil {
			return err
		}
	}
	return nil
}

// required is the problem with the required field name whose value is v, if it is unset or blank;
// what says what to set it to.
func required(name, v, what string) []string {
	switch {
	case v == "":
		return []string{fmt.Sprintf("set %s: %s", name, what)}
	case strings.TrimSpace(v) == "":
		return []string{fmt.Sprintf("%s is blank: set %s", name, what)}
	}
	return nil
}

// jsonError explains a JSON decoding error, with the line and column where it is.
func jsonError(data []byte, err error) error {
	var syntax *json.SyntaxError
	var typ *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntax):
		line, col := position(data, syntax.Offset)
		return fmt.Errorf("the consumers aren't valid JSON: line %d, column %d: %v", line, col, syntax)
	case errors.As(err, &typ):
		return errors.New("the consumers must be a JSON object with defaults and consumers")
	}
	return fmt.Errorf("the consumers aren't valid JSON: %w", err)
}

// position is the line and column, from 1, of the byte before offset in data: where the decoder
// stopped.
func position(data []byte, offset int64) (line, col int) {
	offset = max(min(offset, int64(len(data))), 1)
	before := data[:offset-1]
	line = bytes.Count(before, []byte("\n")) + 1
	col = int(offset) - (bytes.LastIndexByte(before, '\n') + 1)
	return line, col
}

// Topics are every topic the consumers read or write: each source, then each dead-letter topic.
func Topics(consumers []Consumer) []string {
	var out []string
	for _, r := range consumers {
		out = append(out, r.Topic)
	}
	for _, r := range consumers {
		if r.DeadLetterTopic != "" && !slices.Contains(out, r.DeadLetterTopic) {
			out = append(out, r.DeadLetterTopic)
		}
	}
	return out
}

// The variables that hold the consumers. Exactly one is set.
var (
	InboundConfig = settings.Define(settings.Variable{
		Name:      "INBOUND_CONFIG",
		Required:  "unless INBOUND_CONFIG_FILE is set",
		Multiline: true,
		Example:   ConsumersExample,
		HelpURL:   ConsumersHelpURL,
		Help: "The consumers, as JSON: a `defaults` section, then `consumers`, one per topic, each with its `topic` and " +
			"`endpoint` and any setting that differs from `defaults`. Set this or `INBOUND_CONFIG_FILE`, not both.",
		Docs: "See [Inbound consumers](#inbound-consumers).",
	}, settings.Text)

	InboundConfigFile = settings.Define(settings.Variable{
		Name:     "INBOUND_CONFIG_FILE",
		Required: "unless INBOUND_CONFIG is set",
		Help:     "The path to a file holding the consumers, as `INBOUND_CONFIG` would. Set this or `INBOUND_CONFIG`, not both.",
	}, settings.Text)
)

// ConsumersHelpURL explains the consumers at length.
const ConsumersHelpURL = "https://github.com/Evanthx/nexus-connector-kafka/blob/main/docs/setup.md#inbound-consumers"

// LoadConsumers reads the consumers from INBOUND_CONFIG or the file INBOUND_CONFIG_FILE names, and
// parses them. source says where they came from, for the startup report.
func LoadConsumers(env settings.Env) (consumers []Consumer, source string, err error) {
	inline, path := settings.Get(env, InboundConfig.Name), settings.Get(env, InboundConfigFile.Name)
	var data []byte
	switch {
	case inline == "" && path == "":
		return nil, "", errors.New("set INBOUND_CONFIG to the consumers, as JSON, or INBOUND_CONFIG_FILE to a file holding them")
	case inline != "" && path != "":
		return nil, "", errors.New("set INBOUND_CONFIG or INBOUND_CONFIG_FILE, not both")
	case inline != "":
		data, source = []byte(inline), "INBOUND_CONFIG"
	default:
		data, err = os.ReadFile(path)
		if err != nil {
			return nil, "", fmt.Errorf("INBOUND_CONFIG_FILE: read the consumers: %w", err)
		}
		source = "INBOUND_CONFIG_FILE (" + path + ")"
	}
	consumers, err = ParseConsumers(data)
	if err != nil {
		return nil, "", err
	}
	return consumers, source, nil
}

// consumersRule checks that exactly one of INBOUND_CONFIG and INBOUND_CONFIG_FILE is set, and that the
// consumers in it parse and pass every rule.
func consumersRule(env settings.Env) error {
	_, _, err := LoadConsumers(env)
	return err
}

// ConsumersMarkdown is the docs table of the consumer fields.
func ConsumersMarkdown() string {
	var b strings.Builder
	b.WriteString("| Field | In `defaults` | Default | Meaning |\n|---|---|---|---|\n")
	for _, f := range ConsumerFields {
		where := "yes"
		if f.ConsumerOnly {
			where = "no: on each consumer"
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s |\n", f.Name, where, f.Default, strings.ReplaceAll(f.Help, "|", `\|`))
	}
	return b.String()
}

// ConsumersExample is a configuration with two consumers: defaults lists every field that can have a
// default, the first consumer only what can't (topic, endpoint and group), and the second every consumer
// field but deadLetterTopic, since it deletes dead letters instead. TestConsumersExample fails if a field is
// added without updating it, or if its defaults stop matching the built-in ones (service and
// operation, which have none, name the contract's).
const ConsumersExample = `{
  "defaults": {
    "service": "KafkaMessageReceiver",
    "operation": "receive",
    "startFrom": "oldest",
    "deadLetterTopic": "dead-letters",
    "deleteDeadLetters": false,
    "byteValues": false,
    "operationTimeout": "24h"
  },
  "consumers": [
    { "topic": "orders", "endpoint": "orders-receiver", "group": "orders-reader" },
    {
      "topic": "customers",
      "endpoint": "customers-receiver",
      "group": "customers-reader",
      "service": "KafkaMessageReceiver",
      "operation": "receive",
      "startFrom": "newest",
      "deleteDeadLetters": true,
      "byteValues": true,
      "operationTimeout": "1h"
    }
  ]
}
`

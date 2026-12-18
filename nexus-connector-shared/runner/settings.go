package runner

import (
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/logging"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// This file is the settings each program reads: the connector's own, which its Program declares,
// with the runner's added around them, and how the startup log shows them.

// TaskQueueEnvVar names the task queue the Outbound Connector polls and its Nexus endpoint
// targets. It is required: with no default, two deployments never share one by accident.
const TaskQueueEnvVar = "NEXUS_TASK_QUEUE"

// TaskQueue is the Outbound Connector's task queue variable.
var TaskQueue = settings.Define(settings.Variable{
	Name:     TaskQueueEnvVar,
	Required: "yes",
	Help: "The task queue the " + OutboundName + " polls and its Nexus endpoint targets. " +
		"There is no default. Give each " + OutboundName + " in a namespace its own.",
}, settings.RequiredText(TaskQueueEnvVar, "the task queue the "+OutboundName+"'s Nexus endpoint targets"))

// OutboundSettings is every variable the Outbound Connector reads: the task queue, the connector's
// own, logging, then Temporal. The docs and the setup page list exactly these.
func OutboundSettings(p OutboundProgram) *settings.Program {
	sections := []*settings.Section{{Title: "Nexus service", Variables: []*settings.Variable{TaskQueue.Variable}}}
	sections = append(sections, p.Settings...)
	sections = append(sections, logging.Section(), settings.Temporal{
		NamespaceHelp: "The namespace the " + OutboundName + " runs in. Its Nexus endpoint must target it and `" + TaskQueueEnvVar +
			"`. There is no default: the " + OutboundName + " won't start unless this or the profile file sets it.",
	}.Section())
	return &settings.Program{ID: "outbound", Name: OutboundName, Command: OutboundCommand, Sections: sections}
}

// InboundSettings is every variable the Inbound Connector reads: the connector's own, logging, then
// Temporal.
func InboundSettings(p InboundProgram) *settings.Program {
	sections := append([]*settings.Section{}, p.Settings...)
	sections = append(sections, logging.Section(), settings.Temporal{
		NamespaceHelp: "The namespace the " + InboundName + " starts its Nexus operations in. It needs standalone Nexus " +
			"operations enabled. There is no default: the " + InboundName + " won't start unless this or the profile file sets it.",
	}.Section())
	return &settings.Program{ID: "inbound", Name: InboundName, Command: InboundCommand, Sections: sections}
}

// Configure loads and checks every variable of all in env, runs p's VerifyConfigurationValues if
// every variable is valid, then configures conn. It returns VerifyConfigurationValues' warnings,
// whether conn was configured (and so must be released), and every problem found. Both programs
// and the setup page configure a connector with it.
func Configure(all *settings.Program, p Program, conn Connector, env settings.Env) (warnings []string, configured bool, err error) {
	values, err := all.Load(env)
	if err != nil {
		return nil, false, err
	}
	if p.VerifyConfigurationValues != nil {
		var problems error
		warnings, problems = p.VerifyConfigurationValues(values, env)
		if problems != nil {
			return warnings, false, problems
		}
	}
	if err := conn.ConfigureConnector(values, env); err != nil {
		return warnings, false, err
	}
	return warnings, true, nil
}

// cantStart is the startup log's only statement when a problem was found before it was written.
const cantStart = "Nothing: it can't start until the problems below are fixed."

// invalid marks a value in the startup log that failed its check; the problems after the log say
// why.
const invalid = " (invalid: see below)"

// settingsReport is sections for the startup log: each variable's value as env sets it, its
// default if it isn't set, and never a secret's value. A value that fails its check is shown as
// given and marked invalid.
func settingsReport(sections []*settings.Section, env settings.Env) []report.Section {
	var out []report.Section
	for _, s := range sections {
		rs := report.Section{Title: s.Title}
		for _, v := range s.Variables {
			value := shown(env, v.Name, v.Default, v.Secret, v.Mask)
			if v.Check(settings.Get(env, v.Name)) != nil {
				value += invalid
			}
			rs.Settings = append(rs.Settings, report.Setting{Name: v.Name, Value: value})
		}
		for _, f := range s.Families {
			bad := f.Check(env) != nil
			for _, instance := range f.Instances(env) {
				for _, m := range f.Members {
					name := f.Name(instance, m)
					value := shown(env, name, "", m.Secret, nil)
					if bad {
						value += invalid
					}
					rs.Settings = append(rs.Settings, report.Setting{Name: name, Value: value})
				}
			}
		}
		out = append(out, rs)
	}
	return out
}

// shown is how the startup log shows the variable name: its value, masked if mask is set, "set
// (hidden)" if it is secret, or its default, marked, if it isn't set.
func shown(env settings.Env, name, def string, secret bool, mask func(string) (string, []string)) string {
	value := settings.Get(env, name)
	switch {
	case value == "" && def != "":
		return def + " (default)"
	case value == "":
		return "not set"
	case secret:
		return "set (hidden)"
	case mask != nil:
		masked, _ := mask(value)
		return masked
	}
	return value
}

// warningLines are VerifyConfigurationValues' warnings as the startup log's statements.
func warningLines(warnings []string) []string {
	lines := make([]string, len(warnings))
	for i, w := range warnings {
		lines[i] = "Warning: " + w
	}
	return lines
}

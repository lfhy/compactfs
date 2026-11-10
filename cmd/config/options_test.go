package config

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	lfhflag "github.com/lfhy/flag"
)

func TestConfigArgumentsAndHelpRespectCompleteSchema(t *testing.T) {
	schema := lfhflag.NewFlagSet("complete child options", lfhflag.ContinueOnError)
	schema.Bool("new-boolean", false, "boolean")
	schema.Alias("new-boolean", "nb")
	schema.String("metadata", "", "path")
	schema.Int("port", 7410, "port")
	schema.ConfigFiles().Name("config").Alias("c")
	for _, test := range []struct {
		args []string
		want []string
		help bool
	}{
		{[]string{"-nb", "-c", "child.toml", "--port", "7548", "--config=own.toml"}, []string{"-c", "child.toml", "--config=own.toml"}, false},
		{[]string{"--metadata", "-c", "--config", "own.toml"}, []string{"--config", "own.toml"}, false},
		{[]string{"--metadata=-c", "--config=", "--", "-c", "ignored.toml", "--help"}, []string{"--config="}, false},
		{[]string{"--metadata", "--help"}, nil, false},
		{[]string{"--new-boolean=false", "--help"}, nil, true},
		{[]string{"--metadata", "--help", "-h"}, nil, true},
	} {
		if got := ConfigArguments(schema, test.args); !reflect.DeepEqual(got, test.want) {
			t.Errorf("ConfigArguments(%v)=%v, want %v", test.args, got, test.want)
		}
		if got := HelpRequested(schema, test.args); got != test.help {
			t.Errorf("HelpRequested(%v)=%v, want %v", test.args, got, test.help)
		}
	}
}

func TestOptionPresentUsesRegisteredTypesAndAliases(t *testing.T) {
	flags := lfhflag.NewFlagSet("options", lfhflag.ContinueOnError)
	flags.Bool("new-feature", false, "new boolean option")
	flags.Alias("new-feature", "nf")
	flags.String("metadata", "", "metadata path")
	flags.Alias("metadata", "m")
	flags.String("gw", "", "gateway")
	flags.Alias("gw", "gateway")
	tests := []struct {
		args []string
		want bool
	}{
		{[]string{"--new-feature", "-gw", "host:7420"}, true},
		{[]string{"-nf", "-gateway=host:7420"}, true},
		{[]string{"--new-feature=false", "-gw", "host:7420"}, true},
		{[]string{"--metadata", "-gw"}, false},
		{[]string{"-m", "-gw"}, false},
		{[]string{"--metadata=-gw"}, false},
		{[]string{"--", "-gw", "host:7420"}, false},
		{[]string{"--metadata", "--", "-gw", "host:7420"}, false},
	}
	for _, test := range tests {
		if got := OptionPresent(flags, test.args, "gw"); got != test.want {
			t.Errorf("OptionPresent(%v)=%v, want %v", test.args, got, test.want)
		}
	}
}

func TestServiceSelectorUsesActualBooleanFlags(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "gateway-7547.toml"), "[gateway]\nport=7547\nhost='selected-instance'\n")
	for _, args := range [][]string{{"--experimental-feature", "--port", "7547"}, {"-ef", "--port=7547"}} {
		flags, info, err := ServiceFlagSet("gateway", 7420)
		if err != nil {
			t.Fatal(err)
		}
		var host string
		flags.Bool("experimental-feature", false, "registered after construction")
		flags.Alias("experimental-feature", "ef")
		flags.IntConfig("port", "gateway", "port", 7420, "port")
		flags.StringConfigVar(&host, "host", "gateway", "host", "default", "host")
		if err := info.Parse(flags, args); err != nil || info.Port != 7547 || host != "selected-instance" {
			t.Fatalf("late registered bool args=%v host=%q info=%+v err=%v", args, host, info, err)
		}
	}
}

func TestNewServiceConfigDefersFileLoadingUntilFlagsAreBound(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "auth.toml"), "invalid TOML {{")
	info, err := NewServiceConfig("auth", 7430)
	if err != nil || info == nil {
		t.Fatalf("constructor read invalid input: %v", err)
	}
	flags := lfhflag.NewFlagSet("deferred auth", lfhflag.ContinueOnError)
	flags.SetOutput(&strings.Builder{})
	flags.IntConfig("port", "auth", "port", 7430, "port")
	if err := info.Parse(flags, nil); err == nil {
		t.Fatal("Parse ignored malformed service config")
	}
}

func TestServiceSelectSeparatesChildSchemaFromSupervisorParsing(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "config.toml"), "[meta]\nport=7540\nhost='global'\n")
	serviceConfigWrite(t, filepath.Join(directory, "meta.toml"), "[meta]\nport=7541\nhost='public'\n")
	serviceConfigWrite(t, filepath.Join(directory, "meta-7548.toml"), "[meta]\nport=7548\nhost='selected-instance'\n")
	schema := lfhflag.NewFlagSet("complete child", lfhflag.ContinueOnError)
	port := schema.Int("port", 7410, "port")
	feature := schema.Bool("new-feature", false, "boolean")
	schema.String("metadata", "", "path")
	info, err := NewServiceConfig("meta", 7410)
	if err != nil {
		t.Fatal(err)
	}
	if err := info.Select(schema, []string{"--new-feature", "--metadata", "-c", "--port", "7548"}); err != nil {
		t.Fatal(err)
	}
	if *port != 7410 || *feature || info.Port != 7548 || info.GlobalPath != filepath.Join(directory, "config.toml") {
		t.Fatalf("selection changed child flags or chose wrong paths: port=%d feature=%v info=%+v", *port, *feature, info)
	}
	own := lfhflag.NewFlagSet("supervisor own options", lfhflag.ContinueOnError)
	var host string
	own.StringConfigVar(&host, "host", "meta", "host", "default", "host")
	own.ConfigFiles(info.GlobalPath, info.PublicPath, info.InstancePath).Name("config").Alias("c")
	if err := own.Parse(nil); err != nil || host != "selected-instance" {
		t.Fatalf("supervisor own parse host=%q, err=%v", host, err)
	}
	serviceConfigWrite(t, filepath.Join(directory, "meta.toml"), "invalid TOML {{")
	if err := info.Select(schema, []string{"--new-feature", "--help"}); err != nil {
		t.Fatalf("selection ignored true help token: %v", err)
	}
	if err := info.Select(schema, []string{"--metadata", "--help"}); err == nil {
		t.Fatal("literal help value bypassed malformed input")
	}
}

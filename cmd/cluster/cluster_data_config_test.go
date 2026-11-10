package clustercli

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDataRequestDeadlineAndPlacementPolicyConfig(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	config := filepath.Join(t.TempDir(), "data.toml")
	if err := os.WriteFile(config, []byte("[data]\ncredentials = '/unused/data.json'\nrequest_timeout = '3s'\nweight = 2\ndraining = true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := &serverCommand{}
	if err := command.Init("data", "-c", config); err != nil {
		t.Fatal(err)
	}
	if command.dataRequestTimeout != 3*time.Second || command.dataWeight != 2 || !command.dataDraining {
		t.Fatalf("data TOML not applied: timeout=%s weight=%v draining=%v", command.dataRequestTimeout, command.dataWeight, command.dataDraining)
	}
	command = &serverCommand{}
	if err := command.Init("data", "-c", config, "--request-timeout", "5s", "--weight", "4", "--draining=false"); err != nil {
		t.Fatal(err)
	}
	if command.dataRequestTimeout != 5*time.Second || command.dataWeight != 4 || command.dataDraining {
		t.Fatal("CLI did not override Data TOML")
	}
	for _, invalid := range []string{"0s", "-1s"} {
		command = &serverCommand{}
		if err := command.Init("data", "-c", config, "--request-timeout", invalid); err == nil {
			t.Fatalf("invalid data deadline %s accepted", invalid)
		}
	}
}

func TestMetaMaintenanceConfigAndOverride(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	config := filepath.Join(t.TempDir(), "meta.toml")
	if err := os.WriteFile(config, []byte("[meta]\ncredentials = '/unused/meta.json'\n[meta.maintenance]\ninterval = '27s'\ngc = true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := &serverCommand{}
	if err := command.Init("meta", "-c", config); err != nil {
		t.Fatal(err)
	}
	if command.maintenanceInterval != 27*time.Second || !command.maintenanceGC {
		t.Fatal("Meta maintenance TOML was ignored")
	}
	command = &serverCommand{}
	if err := command.Init("meta", "-c", config, "--maintenance-interval", "0", "--maintenance-gc=false"); err != nil {
		t.Fatal(err)
	}
	if command.maintenanceInterval != 0 || command.maintenanceGC {
		t.Fatal("CLI did not disable background maintenance and GC")
	}
}

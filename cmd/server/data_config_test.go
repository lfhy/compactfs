package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDataRequestDeadlineAndPlacementPolicyConfig(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	config := filepath.Join(t.TempDir(), "data.toml")
	if err := os.WriteFile(config, []byte("[data]\ncredentials = '/unused/data.json'\nrequest_timeout = '3s'\nweight = 2\ndraining = true\nprotection_ttl = '250ms'\nmin_gc_age = '100ms'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("data", "-c", config); err != nil {
		t.Fatal(err)
	}
	if command.dataRequestTimeout != 3*time.Second || command.dataWeight != 2 || !command.dataDraining || command.dataProtectionTTL != 250*time.Millisecond || command.dataMinGCAge != 100*time.Millisecond {
		t.Fatalf("data TOML not applied: timeout=%s weight=%v draining=%v protection=%s min-gc=%s", command.dataRequestTimeout, command.dataWeight, command.dataDraining, command.dataProtectionTTL, command.dataMinGCAge)
	}
	command = &Command{}
	if err := command.Init("data", "-c", config, "--request-timeout", "5s", "--weight", "4", "--draining=false", "--protection-ttl", "300ms", "--min-gc-age", "150ms"); err != nil {
		t.Fatal(err)
	}
	if command.dataRequestTimeout != 5*time.Second || command.dataWeight != 4 || command.dataDraining || command.dataProtectionTTL != 300*time.Millisecond || command.dataMinGCAge != 150*time.Millisecond {
		t.Fatal("CLI did not override Data TOML")
	}
	for _, invalid := range []string{"0s", "-1s"} {
		command = &Command{}
		if err := command.Init("data", "-c", config, "--request-timeout", invalid); err == nil {
			t.Fatalf("invalid data deadline %s accepted", invalid)
		}
	}
	for _, flag := range []string{"--protection-ttl", "--min-gc-age"} {
		for _, invalid := range []string{"-1ms", "500us", "25h"} {
			command = &Command{}
			if err := command.Init("data", "-c", config, flag, invalid); err == nil {
				t.Fatalf("invalid %s %s accepted", flag, invalid)
			}
		}
	}
}

func TestMetaMaintenanceConfigAndOverride(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	config := filepath.Join(t.TempDir(), "meta.toml")
	if err := os.WriteFile(config, []byte("[meta]\ncredentials = '/unused/meta.json'\n[meta.maintenance]\ninterval = '27s'\ngc = true\ngc_grace = '500ms'\n[meta.placement]\nprepare_ttl = '250ms'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("meta", "-c", config); err != nil {
		t.Fatal(err)
	}
	if command.maintenanceInterval != 27*time.Second || !command.maintenanceGC || command.maintenanceGCGrace != 500*time.Millisecond || command.placementPrepareTTL != 250*time.Millisecond {
		t.Fatal("Meta maintenance TOML was ignored")
	}
	command = &Command{}
	if err := command.Init("meta", "-c", config, "--maintenance-interval", "0", "--maintenance-gc=false", "--maintenance-gc-grace", "300ms", "--placement-prepare-ttl", "100ms"); err != nil {
		t.Fatal(err)
	}
	if command.maintenanceInterval != 0 || command.maintenanceGC || command.maintenanceGCGrace != 300*time.Millisecond || command.placementPrepareTTL != 100*time.Millisecond {
		t.Fatal("CLI did not disable background maintenance and override GC/placement retention")
	}
	for _, flag := range []string{"--maintenance-gc-grace", "--placement-prepare-ttl"} {
		for _, invalid := range []string{"-1ms", "500us", "25h"} {
			command = &Command{}
			if err := command.Init("meta", "-c", config, flag, invalid); err == nil {
				t.Fatalf("invalid %s %s accepted", flag, invalid)
			}
		}
	}
}

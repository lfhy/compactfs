package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRemoteWholeFileCoalesceConfiguration(t *testing.T) {
	credentials := filepath.Join(clientRoleDirectory(t), "client.json")
	for _, block := range []bool{false, true} {
		command, group := "compactfs mount", "storage"
		if block {
			command, group = "compactfs blk", "block.storage"
		}
		p, flags, err := Flags(command, block)
		if err != nil {
			t.Fatal(err)
		}
		config := filepath.Join(t.TempDir(), "coalesce.toml")
		content := "[" + group + ".remote]\nwhole_file_coalesce_window='1ms'\nwhole_file_coalesce_max=4\n"
		if err := os.WriteFile(config, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		if err := flags.Parse([]string{"--config", config, "--cluster-credentials", credentials}); err != nil {
			t.Fatal(err)
		}
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
		coalesce, err := p.RemoteWholeFileCoalesce()
		if err != nil || coalesce == nil || coalesce.Window != time.Millisecond || coalesce.MaxItems != 4 {
			t.Fatalf("coalesce %+v %v", coalesce, err)
		}
		if p.Remote().WholeFileCoalesce == nil || p.Remote().WholeFileCoalesce.MaxItems != 4 {
			t.Fatalf("profile remote did not carry coalescing: %+v", p.Remote())
		}
	}
	for _, args := range [][]string{
		{"--client-whole-file-coalesce-window=26ms"},
		{"--client-whole-file-coalesce-window=-1ms"},
		{"--client-whole-file-coalesce=bogus"},
		{"--client-whole-file-coalesce-window=1ms", "--client-whole-file-coalesce-max=1"},
		{"--client-whole-file-coalesce-window=1ms", "--client-whole-file-coalesce-max=9"},
	} {
		p, flags, err := Flags("compactfs mount", false)
		if err != nil {
			t.Fatal(err)
		}
		if err := flags.Parse(append([]string{"--config=", "--cluster-credentials", credentials}, args...)); err != nil {
			t.Fatal(err)
		}
		if err := p.Validate(); err == nil {
			t.Fatalf("invalid coalescing accepted %v", args)
		}
	}
	p, flags, err := Flags("compactfs mount", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--cluster-credentials", credentials}); err != nil {
		t.Fatal(err)
	}
	if coalesce, err := p.RemoteWholeFileCoalesce(); err != nil || coalesce == nil || coalesce.Window != 25*time.Microsecond || coalesce.MaxItems != 8 || !coalesce.Optional {
		t.Fatalf("default coalescing is not the optional 25µs auto policy: %+v %v", coalesce, err)
	}
	p, flags, err = Flags("compactfs mount", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--cluster-credentials", credentials, "--client-whole-file-coalesce=off"}); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	if coalesce, err := p.RemoteWholeFileCoalesce(); err != nil || coalesce != nil {
		t.Fatalf("explicit off did not restore the scalar lane: %+v %v", coalesce, err)
	}
	p, flags, err = Flags("compactfs mount", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--client-whole-file-coalesce-window=1ms"}); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err == nil {
		t.Fatal("local profile accepted a remote-only coalescing window")
	}
}

package storage

import (
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/option"
)

func TestRemoteConsistencyFlagsAndDefaults(t *testing.T) {
	credentials := filepath.Join(clientRoleDirectory(t), "client.json")
	p, flags, err := Flags("compactfs mount", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--cluster-credentials", credentials}); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	got, err := p.RemoteConsistency()
	if err != nil || got.Mode != option.ConsistencyStrict || got.HomeEpoch != "" || got.MinSeq != 0 {
		t.Fatalf("default consistency: %+v %v", got, err)
	}

	p, flags, err = Flags("compactfs blk", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--cluster-credentials", credentials, "--consistency", "eventual", "--home-epoch", "term-3", "--min-seq", "41"}); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	got, err = p.RemoteConsistency()
	if err != nil || got.Mode != option.ConsistencyEventual || got.HomeEpoch != "term-3" || got.MinSeq != 41 {
		t.Fatalf("configured consistency: %+v %v", got, err)
	}
}

func TestRemoteConsistencyRejectsInvalidMode(t *testing.T) {
	credentials := filepath.Join(clientRoleDirectory(t), "client.json")
	p, flags, err := Flags("compactfs mount", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--cluster-credentials", credentials, "--consistency", "relaxed"}); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err == nil {
		t.Fatal("invalid consistency mode accepted")
	}
}

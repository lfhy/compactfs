package clustercli

import (
	"testing"

	"github.com/lfhy/compactfs/cmd/storage"
)

func testStorageProfile(t *testing.T, args ...string) *storage.Profile {
	t.Helper()
	profile, flags, err := storage.Flags("compactfs server meta", false)
	if err != nil {
		t.Fatal(err)
	}
	if err = flags.Parse(append([]string{"--config=", "--cache=", "--writeback=false"}, args...)); err != nil {
		t.Fatal(err)
	}
	return profile
}

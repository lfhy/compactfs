package chunk

import (
	"strings"
	"testing"
)

func TestXXH3CanonicalDigestAndSharding(t *testing.T) {
	// xxHash's unseeded XXH3-128 empty-input vector, high half first.
	const empty = "99aa06d3014798d86001c324468d497f"
	if got := Hash(nil); got != empty {
		t.Fatalf("XXH3-128 canonical digest = %s, want %s", got, empty)
	}
	if got, err := Key(empty); err != nil || got != "chunks/xxh3-128/99/aa/"+empty {
		t.Fatalf("algorithm namespace or digest sharding changed: %s %v", got, err)
	}
	seen := make(map[string]bool)
	for i := 0; i < 256; i++ {
		hash := Hash([]byte{byte(i)})
		if len(hash) != HashSize*2 {
			t.Fatalf("digest length = %d", len(hash))
		}
		seen[hash[:2]] = true
	}
	if len(seen) < 128 {
		t.Fatalf("content did not spread across cache shards: %d", len(seen))
	}
}

func TestKeyRejectsInvalidAndObsoleteDigests(t *testing.T) {
	for _, hash := range []string{"", "abc", strings.Repeat("a", 31), strings.Repeat("a", 33), strings.Repeat("a", 64),
		strings.Repeat("A", 32), strings.Repeat("g", 32), "../" + strings.Repeat("a", 29)} {
		if key, err := Key(hash); err == nil {
			t.Errorf("invalid hash %q accepted as %q", hash, key)
		}
		if err := ValidateHash(hash); err == nil {
			t.Errorf("invalid hash %q passed validation", hash)
		}
	}
}

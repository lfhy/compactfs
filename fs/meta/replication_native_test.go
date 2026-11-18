package meta

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestNativeReplicatedApplyAndWatermarkRecoverTogether(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata")
	e, err := Open(Options{Path: path, Engine: EngineNative, SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if e != nil {
			_ = e.Close()
		}
	})
	bucket, key := []byte("future-extension"), []byte("\xff/key")
	payload, err := PrepareReplication(ctx, e, func(tx Tx) error {
		if err := tx.Put(bucket, key, []byte("first")); err != nil {
			return err
		}
		return tx.Put(bucket, []byte("empty"), nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.View(ctx, func(tx ReadTx) error {
		if _, err := tx.Get(bucket, key); !errors.Is(err, ErrNotFound) {
			t.Fatal("prepare changed base", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(ctx, e, "namespace", 9, payload); err != nil {
		t.Fatal(err)
	}
	bad := []byte(`{"version":6,"operations":[{"bucket":"ZnV0dXJlLWV4dGVuc2lvbg==","key":"/y9rZXk=","value":"cGFydGlhbA=="},{"bucket":"","key":"eA=="}]}`)
	if err := ApplyReplication(ctx, e, "namespace", 12, bad); err == nil {
		t.Fatal("accepted invalid second edit")
	}
	verify := func(engine Engine) {
		t.Helper()
		seq, err := ReadReplicatedSequence(ctx, engine, "namespace")
		if err != nil || seq != 9 {
			t.Fatal("wrong recovered marker", seq, err)
		}
		if err := engine.View(ctx, func(tx ReadTx) error {
			v, err := tx.Get(bucket, key)
			if err != nil {
				return err
			}
			if string(v) != "first" {
				t.Fatalf("failed apply changed value: %q", v)
			}
			v, err = tx.Get(bucket, []byte("empty"))
			if err == nil && len(v) != 0 {
				t.Fatal("empty value changed")
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	verify(e)
	// An older application cannot alter either live keys or the replay marker.
	if err := ApplyReplication(ctx, e, "namespace", 8, bad); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e, err = Open(Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	verify(e)
	if err := e.(Compactor).Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e, err = Open(Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	verify(e)
}

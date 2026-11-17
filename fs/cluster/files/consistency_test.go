package files

import (
	"context"
	"encoding/json"
	"errors"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/option"
)

func TestVolumeInfoHomeFenceJSONRoundTrip(t *testing.T) {
	input := VolumeInfo{Version: Version, VolumeID: "v", HomeEpoch: "epoch-a", MinSeq: 19, Consistency: option.ConsistencyEventual}
	raw, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	var got VolumeInfo
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.HomeEpoch != input.HomeEpoch || got.MinSeq != input.MinSeq || got.Consistency != input.Consistency {
		t.Fatalf("volume fence changed over wire: input=%+v got=%+v json=%s", input, got, raw)
	}
}

func TestDialRejectsInvalidConsistencyBeforeNetwork(t *testing.T) {
	_, err := Dial(context.Background(), ClientConfig{Server: "http://127.0.0.1:1", Consistency: option.ConsistencyConfig{Mode: "invalid"}})
	if err == nil || !errors.Is(err, syscall.EINVAL) && err.Error() != `consistency mode must be "strict" or "eventual"` {
		t.Fatalf("invalid mode error: %v", err)
	}
}

func TestReconnectRejectsChangedHomeEpoch(t *testing.T) {
	f := newReconnectFixture(t)
	f.client.config.Consistency = option.ConsistencyConfig{Mode: option.ConsistencyStrict, HomeEpoch: "epoch-a", MinSeq: 3}
	f.client.info.HomeEpoch, f.client.info.MinSeq = "epoch-a", 3
	next := *f.volume.Load()
	next.HomeEpoch, next.MinSeq = "epoch-b", 3
	f.volume.Store(&next)
	f.disconnect()
	if _, err := f.client.GetAttr(context.Background(), 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("changed home epoch accepted: %v", err)
	}
	if got := f.client.connectionGeneration(); got != 1 {
		t.Fatalf("stale reconnect installed generation %d", got)
	}
}

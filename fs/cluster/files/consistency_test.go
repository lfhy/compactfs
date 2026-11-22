package files

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/option"
)

func TestVolumeInfoHomeFenceJSONRoundTrip(t *testing.T) {
	input := VolumeInfo{Version: Version, VolumeID: "v", HomeEpoch: "epoch-a", MinSeq: 19, Consistency: option.ConsistencyEventual, WriterRenewObjects: true}
	raw, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	var got VolumeInfo
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.HomeEpoch != input.HomeEpoch || got.MinSeq != input.MinSeq || got.Consistency != input.Consistency || got.WriterRenewObjects != input.WriterRenewObjects {
		t.Fatalf("volume fence changed over wire: input=%+v got=%+v json=%s", input, got, raw)
	}
}

func TestDialRejectsInvalidConsistencyBeforeNetwork(t *testing.T) {
	_, err := Dial(context.Background(), ClientConfig{Server: "http://127.0.0.1:1", Consistency: option.ConsistencyConfig{Mode: "invalid"}})
	if err == nil || !errors.Is(err, syscall.EINVAL) && err.Error() != `consistency mode must be "strict" or "eventual"` {
		t.Fatalf("invalid mode error: %v", err)
	}
}

func TestHomeFenceRejectsInvalidServerState(t *testing.T) {
	for _, state := range []VolumeInfo{
		{Consistency: "unknown"},
		{Consistency: "EVENTUAL"},
		{HomeEpoch: "\x00"},
		{HomeEpoch: " epoch-a "},
		{HomeEpoch: strings.Repeat("a", 257)},
	} {
		if err := validateHomeWriter(&state, option.ConsistencyConfig{Mode: option.ConsistencyEventual}); !errors.Is(err, syscall.ESTALE) {
			t.Errorf("invalid remote state accepted: %+v: %v", state, err)
		}
	}
	for _, cfg := range []option.ConsistencyConfig{{HomeEpoch: "epoch-b"}, {MinSeq: 4}} {
		if err := validateHomeWriter(&VolumeInfo{HomeEpoch: "epoch-a", MinSeq: 3}, cfg); !errors.Is(err, syscall.ESTALE) {
			t.Errorf("remote below requested fence accepted: %+v: %v", cfg, err)
		}
	}
}

func TestReconnectRejectsChangedHomeEpoch(t *testing.T) {
	f := newReconnectFixture(t, func(volume *VolumeInfo, cfg *ClientConfig) {
		cfg.Consistency = option.ConsistencyConfig{Mode: option.ConsistencyStrict, HomeEpoch: "epoch-a", MinSeq: 3}
		volume.HomeEpoch, volume.MinSeq = "epoch-a", 3
	})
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

func TestDialChecksServerConsistency(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 4096)
	var state atomic.Pointer[MetadataState]
	f.server.cfg.MetadataState = func(context.Context) (MetadataState, error) { return *state.Load(), nil }
	for _, serverMode := range []option.ConsistencyMode{"", option.ConsistencyStrict, option.ConsistencyEventual} {
		for _, clientMode := range []option.ConsistencyMode{"", option.ConsistencyStrict, option.ConsistencyEventual} {
			t.Run(string(serverMode)+"/"+string(clientMode), func(t *testing.T) {
				state.Store(&MetadataState{Consistency: serverMode, HomeEpoch: "epoch-a", MinSeq: 3})
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				client, err := Dial(ctx, ClientConfig{Server: f.http.URL, ClusterID: "integration", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret, Consistency: option.ConsistencyConfig{Mode: clientMode}})
				if serverMode == option.ConsistencyEventual && clientMode != option.ConsistencyEventual {
					if !errors.Is(err, syscall.ESTALE) {
						t.Fatalf("strict client accepted eventual server: %v", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if got := client.HomeWriter(); got != (option.HomeWriter{Epoch: "epoch-a", MinSeq: 3}) {
					t.Fatalf("home fence=%+v", got)
				}
				if err := client.Close(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestServerMetadataStateSamplesGatedVisiblePosition(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 4096)
	var sequence atomic.Uint64
	var calls atomic.Uint64
	var denied atomic.Bool
	var failed atomic.Bool
	sequence.Store(3)
	f.server.cfg.HomeEpoch, f.server.cfg.MinSeq = "static-epoch", 99
	f.server.cfg.Gate = func(context.Context) error {
		if denied.Load() {
			return syscall.EACCES
		}
		return nil
	}
	f.server.cfg.MetadataState = func(context.Context) (MetadataState, error) {
		calls.Add(1)
		if failed.Load() {
			return MetadataState{}, syscall.EIO
		}
		return MetadataState{Consistency: option.ConsistencyEventual, HomeEpoch: "visible-epoch", MinSeq: sequence.Load()}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := Dial(ctx, ClientConfig{Server: f.http.URL, ClusterID: "integration", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret, Consistency: option.ConsistencyConfig{Mode: option.ConsistencyEventual}})
	if err != nil {
		t.Fatal(err)
	}
	f.clients = append(f.clients, client)
	sequence.Store(8)
	r, err := client.call(ctx, "volume", request{})
	if err != nil || r.Volume == nil || r.Volume.HomeEpoch != "visible-epoch" || r.Volume.MinSeq != 8 || r.Volume.Consistency != option.ConsistencyEventual {
		t.Fatalf("dynamic handshake volume=%+v error=%v", r.Volume, err)
	}
	before := calls.Load()
	denied.Store(true)
	r, err = client.call(ctx, "volume", request{})
	if !errors.Is(err, syscall.EACCES) || r.Volume != nil || calls.Load() != before {
		t.Fatalf("denied handshake volume=%+v error=%v callbacks=%d/%d", r.Volume, err, calls.Load(), before)
	}
	denied.Store(false)
	failed.Store(true)
	r, err = client.call(ctx, "volume", request{})
	if !errors.Is(err, syscall.EIO) || r.Volume != nil {
		t.Fatalf("failed state fell back to static fence: volume=%+v error=%v", r.Volume, err)
	}
}

func TestReconnectChecksConsistencyCompatibility(t *testing.T) {
	for _, mode := range []option.ConsistencyMode{option.ConsistencyStrict, option.ConsistencyEventual} {
		for _, nextMode := range []option.ConsistencyMode{"", option.ConsistencyStrict, option.ConsistencyEventual, "unknown"} {
			t.Run(string(mode)+"/"+string(nextMode), func(t *testing.T) {
				f := newReconnectFixture(t, func(volume *VolumeInfo, cfg *ClientConfig) {
					volume.HomeEpoch, volume.MinSeq = "epoch-a", 3
					cfg.Consistency.Mode = mode
				})
				next := *f.volume.Load()
				next.Consistency, next.MinSeq = nextMode, 8
				f.volume.Store(&next)
				f.disconnect()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_, err := f.client.GetAttr(ctx, 1)
				if nextMode == "unknown" || mode == option.ConsistencyStrict && nextMode == option.ConsistencyEventual {
					if !errors.Is(err, syscall.ESTALE) || f.client.connectionGeneration() != 1 {
						t.Fatalf("incompatible reconnect accepted: error=%v generation=%d", err, f.client.connectionGeneration())
					}
					return
				}
				if err != nil || f.client.connectionGeneration() != 2 {
					t.Fatalf("compatible reconnect failed: error=%v generation=%d", err, f.client.connectionGeneration())
				}
				if got := f.client.HomeWriter(); got != (option.HomeWriter{Epoch: "epoch-a", MinSeq: 8}) {
					t.Fatalf("reconnect fence=%+v", got)
				}
			})
		}
	}
}

func TestReconnectRetainsLatestSequenceFloorAndInitialEpoch(t *testing.T) {
	for _, changed := range []string{"sequence", "empty-epoch", "invalid-epoch"} {
		t.Run(changed, func(t *testing.T) {
			f := newReconnectFixture(t, func(volume *VolumeInfo, cfg *ClientConfig) {
				volume.MinSeq = 3
				cfg.Consistency.Mode = option.ConsistencyEventual
			})
			next := *f.volume.Load()
			next.MinSeq = 8
			f.volume.Store(&next)
			f.disconnect()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := f.client.GetAttr(ctx, 1); err != nil {
				t.Fatal(err)
			}
			switch changed {
			case "sequence":
				next.MinSeq = 4
			case "empty-epoch":
				next.HomeEpoch = "new-epoch"
			case "invalid-epoch":
				next.HomeEpoch = "\x00"
			}
			f.volume.Store(&next)
			f.disconnect()
			if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("stale reconnect accepted: %v", err)
			}
			if f.client.connectionGeneration() != 2 || f.client.HomeWriter().MinSeq != 8 {
				t.Fatalf("stale reconnect changed accepted fence: generation=%d fence=%+v", f.client.connectionGeneration(), f.client.HomeWriter())
			}
		})
	}
}

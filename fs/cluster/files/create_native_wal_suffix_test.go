package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
)

func newCreateNativeWALFixture(t *testing.T, opt bool, configure func(*ServerConfig)) *cdcConsensusFixture {
	t.Helper()
	hooks := cdcConsensusNodeHooks{}
	if opt {
		hooks.AfterLeaseRegistration = func(_ string, node *cdcConsensusNode) {
			if err := node.a.RegisterNativeWALSuffix("namespace", writerlease.Domain); err != nil {
				t.Fatal(err)
			}
		}
	}
	return newConsensusFixtureAtRoot(t, t.TempDir(), true, false, true, true, false, hooks, configure)
}

func TestCreateNativeWALSuffixThreeVotersJournalTransactionsAndFirstWrites(t *testing.T) {
	for _, count := range []int{1, 8} {
		for _, opt := range []bool{false, true} {
			t.Run(fmt.Sprintf("K%d/opt%t", count, opt), func(t *testing.T) {
				f := newCreateNativeWALFixture(t, opt, nil)
				client, _ := createLeaseClient(t, f.files)
				items := make([]CreateBatchItem, count)
				for i := range items {
					items[i] = CreateBatchItem{Name: fmt.Sprintf("create-native-wal-%d", i), Size: int64(1024 + i)}
				}
				files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
				if err != nil || len(files) != count {
					t.Fatalf("created=%d err=%v", len(files), err)
				}
				groups := f.groupSnapshot()
				if len(groups) != 1 || len(groups[0].payloads) != count+1 || groups[0].raftTx != 2 {
					t.Fatalf("original create range=%+v", groups)
				}
				wantTx := uint64(3)
				if opt {
					wantTx = 2
				}
				for id, node := range f.nodes {
					group := groups[0]
					if group.authorityTx[id] != wantTx || group.namespaceTx[id] != 1 || group.namespaceSyncs[id] != 1 || group.nativeTx[id] != 0 {
						t.Fatalf("%s opt=%t journal/native/sync/placement=%d/%d/%d/%d", id, opt, group.authorityTx[id], group.namespaceTx[id], group.namespaceSyncs[id], group.nativeTx[id])
					}
					status := node.a.Status()
					if status.DomainApplied["namespace"] != group.first || status.DomainApplied[writerlease.Domain] != group.last || status.Pending {
						t.Fatalf("%s incomplete domain cut: %+v", id, status)
					}
					t.Logf("K=%d opt=%t voter=%s AuthorityTx=%d namespaceTx=%d namespaceSync=%d RaftTx=%d commands=%d", count, opt, id, group.authorityTx[id], group.namespaceTx[id], group.namespaceSyncs[id], group.raftTx, len(group.payloads))
				}
				for i, file := range files {
					body := bytes.Repeat([]byte{byte(i + 31)}, int(items[i].Size))
					if n, err := file.WriteAt(f.ctx, body, 0); err != nil || n != len(body) {
						t.Fatalf("write item%d n=%d err=%v", i, n, err)
					}
					publishCommitReadback(t, f.files, file.Inode(), body)
					if err := file.CloseLocal(f.ctx); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}

func TestCreateNativeWALSuffixMalformedLeasePreservesDurableNamespacePrefix(t *testing.T) {
	const count = 3
	f := newCreateNativeWALFixture(t, true, func(cfg *ServerConfig) {
		base := cfg.CreateLeaseBatch
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			return base(ctx, func(call context.Context, first uint64) ([]cm.DomainPayload, error) {
				commands, err := prepare(call, first)
				if err != nil {
					return nil, err
				}
				if len(commands) != count+1 || commands[0].Domain != "namespace" {
					return nil, errors.New("unexpected real create range")
				}
				commands[1].Payload = []byte(`{"operation":"acquire","broken":`)
				return commands, nil
			})
		}
	})
	client, calls := createLeaseClient(t, f.files)
	items := []CreateBatchItem{{Name: "new-suffix-partial-a", Size: 256}, {Name: "new-suffix-partial-b", Size: 512}, {Name: "new-suffix-partial-c", Size: 768}}
	if files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items); err == nil || files != nil || !strings.Contains(err.Error(), "indeterminate") {
		t.Fatalf("partial files=%v err=%v", files, err)
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("uncertain create replayed: %v", calls.methods)
	}
	if !f.files.server.recoveryRequired || !f.namespace.RecoveryRequired() {
		t.Fatal("partial apply did not retain recovery barriers")
	}
	if _, err := f.namespace.LookupAttr(1, items[0].Name); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("partial create published RAM: %v", err)
	}
	f.close(t)
	for id, node := range f.nodes {
		base, err := meta.OpenBolt(filepath.Join(node.directory, "native.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		ns, err := meta.OpenNamespace(ctx, base)
		if err != nil {
			cancel()
			_ = base.Close()
			t.Fatal(err)
		}
		for _, item := range items {
			entry, err := ns.LookupAttr(1, item.Name)
			if err != nil || entry.Inode == 0 || entry.Size != item.Size {
				cancel()
				_ = base.Close()
				t.Fatalf("%s reopened %s=%+v err=%v", id, item.Name, entry, err)
			}
			if _, err := ns.CreateSized(ctx, 1, item.Name, 0o600, 0, 0, item.Size); !errors.Is(err, meta.ErrExists) {
				cancel()
				_ = base.Close()
				t.Fatalf("%s reused uncertain name: %v", id, err)
			}
		}
		cancel()
		if err := base.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

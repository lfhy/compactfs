package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

func replicaGrantRecord(t *testing.T, fixture *readGrantFixture) clusterstore.Record {
	t.Helper()
	leaves, err := chunk.LeafRefs(fixture.entry.Chunks[0])
	if err != nil {
		t.Fatal(err)
	}
	record, err := fixture.server.cfg.Store.ResolveReference(t.Context(), leaves[0])
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func TestDirectReplicaBatchIssuerPreservesExactScopeAndFallback(t *testing.T) {
	for _, batched := range []bool{false, true} {
		for _, operation := range []clusterdata.Operation{clusterdata.Read, clusterdata.Write} {
			name := string(operation) + "/fallback"
			if batched {
				name = string(operation) + "/batch"
			}
			t.Run(name, func(t *testing.T) {
				fixture := newReadGrantFixture(t, 1)
				record := replicaGrantRecord(t, fixture)
				batchCalls := 0
				if batched {
					signer := fixture.server.cfg.Issue
					fixture.server.cfg.Issue = func(context.Context, string, cluster.Grant) (cluster.Credentials, error) {
						t.Fatal("batch signing fell back to the scalar callback")
						return cluster.Credentials{}, nil
					}
					fixture.server.cfg.IssueBatch = func(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
						batchCalls++
						if principal != fixture.principal.AccessKeyID || len(grants) != clusterstore.Replicas {
							t.Fatalf("batch principal=%q grants=%d", principal, len(grants))
						}
						credentials := make([]cluster.Credentials, len(grants))
						for i, grant := range grants {
							var err error
							credentials[i], err = signer(ctx, principal, grant)
							if err != nil {
								return nil, err
							}
						}
						return credentials, nil
					}
				}
				expiry := time.Now().UTC().Add(30 * time.Second)
				grants, err := fixture.server.grants(t.Context(), fixture.principal, record, operation, "plan", "upload", "attempt", expiry)
				if err != nil || len(grants) != clusterstore.Replicas {
					t.Fatalf("replica grants=%d err=%v", len(grants), err)
				}
				if batched && batchCalls != 1 || !batched && batchCalls != 0 || fixture.issued.Load() != clusterstore.Replicas {
					t.Fatalf("batch calls=%d token signatures=%d", batchCalls, fixture.issued.Load())
				}
				for i, grant := range grants {
					claims, _, err := fixture.server.cfg.Authority.VerifyCredentials(grant.Credentials.AccessKeyID, grant.Credentials.SecurityToken, grant.Node.NodeID)
					if err != nil {
						t.Fatal(err)
					}
					expectedTransfer := clusterdata.Transfer{Descriptor: record.Descriptor, NodeID: record.Replicas[i].NodeID, StorageIncarnation: record.Replicas[i].StorageIncarnation, UploadID: "upload", AttemptID: "attempt"}
					expected := cluster.Grant{NamespaceID: "tenant", TargetNodeID: expectedTransfer.NodeID, StorageIncarnation: expectedTransfer.StorageIncarnation, Operation: string(operation), VolumeID: "volume-id", PlanID: "plan", UploadID: "upload", AttemptID: "attempt", Objects: []cluster.ObjectScope{clusterdata.TransferObject(expectedTransfer)}, Expires: expiry, OriginAccessKeyID: "user-ak", CredentialRevision: 7}
					if grant.Transfer != expectedTransfer || !reflect.DeepEqual(claims.Grant, expected) {
						t.Fatalf("replica %d scope=%+v want=%+v transfer=%+v", i, claims.Grant, expected, grant.Transfer)
					}
				}
			})
		}
	}
}

func TestDirectReplicaBatchIssuerRejectsPartialResults(t *testing.T) {
	for _, test := range []string{"signer failure", "short result", "extra result", "canceled result"} {
		t.Run(test, func(t *testing.T) {
			fixture := newReadGrantFixture(t, 1)
			record := replicaGrantRecord(t, fixture)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fixture.server.cfg.IssueBatch = func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
				switch test {
				case "signer failure":
					return make([]cluster.Credentials, 1), errors.New("Auth failed on second replica")
				case "short result":
					return make([]cluster.Credentials, clusterstore.Replicas-1), nil
				case "extra result":
					return make([]cluster.Credentials, clusterstore.Replicas+1), nil
				default:
					cancel()
					return make([]cluster.Credentials, clusterstore.Replicas), nil
				}
			}
			grants, err := fixture.server.grants(ctx, fixture.principal, record, clusterdata.Write, "plan", "upload", "attempt", time.Now().Add(time.Second))
			if err == nil || grants != nil || fixture.issued.Load() != 0 {
				t.Fatalf("partial credentials escaped or fell back: grants=%+v err=%v scalar=%d", grants, err, fixture.issued.Load())
			}
		})
	}
}

func TestDirectReplicaBatchIssuerRequiresRF3BeforeSigning(t *testing.T) {
	fixture := newReadGrantFixture(t, 1)
	record := replicaGrantRecord(t, fixture)
	record.Replicas[0].NodeID = "missing-replica"
	fixture.server.cfg.IssueBatch = func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
		t.Fatal("issued a partial RF3 credential set")
		return nil, nil
	}
	grants, err := fixture.server.grants(t.Context(), fixture.principal, record, clusterdata.Write, "plan", "upload", "attempt", time.Now().Add(time.Second))
	if err == nil || grants != nil || fixture.issued.Load() != 0 {
		t.Fatalf("missing replica grants=%+v err=%v signatures=%d", grants, err, fixture.issued.Load())
	}
}

func TestDirectReplicaBatchIssuerWritesAndReadsRF3(t *testing.T) {
	fixture := newDirectFixture(t, false, "raw")
	var batchCalls atomic.Int64
	fixture.server.cfg.IssueBatch = func(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
		batchCalls.Add(1)
		credentials := make([]cluster.Credentials, len(grants))
		for i, grant := range grants {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var err error
			credentials[i], err = fixture.server.cfg.Authority.Issue(principal, grant)
			if err != nil {
				return nil, err
			}
		}
		return credentials, nil
	}
	file, err := fixture.client.CreateData(t.Context(), 1, "batch-rf3", 0600)
	if err != nil {
		t.Fatal(err)
	}
	raw := bytes.Repeat([]byte("RF3 exact grant batch"), 100)
	if _, err := file.WriteAt(t.Context(), raw, 0); err != nil {
		t.Fatal(err)
	}
	if batchCalls.Load() != 1 {
		t.Fatalf("write batch calls=%d want 1", batchCalls.Load())
	}
	got := make([]byte, len(raw))
	if _, err := file.ReadAt(t.Context(), got, 0); err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("readback err=%v match=%t", err, bytes.Equal(got, raw))
	}
	if batchCalls.Load() != 2 {
		t.Fatalf("write and read batch calls=%d want 2", batchCalls.Load())
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestDirectReadPageBatchIssuerKeepsExactScope(t *testing.T) {
	for _, count := range []int{1, 128, 257} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			fixture := newReadGrantFixture(t, count)
			signer := fixture.server.cfg.Issue
			fixture.server.cfg.Issue = func(context.Context, string, cluster.Grant) (cluster.Credentials, error) {
				t.Fatal("read page used scalar issuer instead of the configured batch issuer")
				return cluster.Credentials{}, nil
			}
			calls := 0
			fixture.server.cfg.IssueBatch = func(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
				calls++
				if len(grants) == 0 || len(grants) > clusterstore.Replicas {
					t.Fatalf("unbounded read page batch: %d", len(grants))
				}
				credentials := make([]cluster.Credentials, len(grants))
				for i, grant := range grants {
					var err error
					credentials[i], err = signer(ctx, principal, grant)
					if err != nil {
						return nil, err
					}
				}
				return credentials, nil
			}
			plan, err := fixture.plan(directGrantFormat)
			if err != nil {
				t.Fatal(err)
			}
			wantCalls := (count + readGrantObjects - 1) / readGrantObjects
			if calls != wantCalls || fixture.issued.Load() != int64(wantCalls*clusterstore.Replicas) {
				t.Fatalf("batch calls=%d signatures=%d want %d/%d", calls, fixture.issued.Load(), wantCalls, wantCalls*clusterstore.Replicas)
			}
			leaves, err := chunk.LeafRefs(fixture.entry.Chunks[0])
			if err != nil {
				t.Fatal(err)
			}
			for index, leaf := range leaves {
				grants := plan.Leaves[leaf.Hash]
				if len(grants) != clusterstore.Replicas || grants[0].Node.NodeID != "data-2" {
					t.Fatalf("read batch lost replicas or local preference: %+v", grants)
				}
				objects := min(readGrantObjects, count-(index/readGrantObjects)*readGrantObjects)
				for _, grant := range grants {
					verifyReadGrant(t, fixture, plan, grant, objects)
				}
			}
		})
	}
}

func TestDirectReadPageBatchIssuerRejectsPartialPlan(t *testing.T) {
	for _, mode := range []string{"failure", "short", "extra", "canceled", "later-batch"} {
		t.Run(mode, func(t *testing.T) {
			count := 1
			if mode == "later-batch" {
				count = 257
			}
			fixture := newReadGrantFixture(t, count)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			fixture.server.cfg.IssueBatch = func(_ context.Context, _ string, grants []cluster.Grant) ([]cluster.Credentials, error) {
				calls++
				switch mode {
				case "failure":
					return make([]cluster.Credentials, 1), errors.New("signer unavailable")
				case "short":
					return make([]cluster.Credentials, len(grants)-1), nil
				case "extra":
					return make([]cluster.Credentials, len(grants)+1), nil
				case "canceled":
					cancel()
				case "later-batch":
					if calls == 2 {
						return nil, errors.New("later batch failed")
					}
				}
				return make([]cluster.Credentials, len(grants)), nil
			}
			plan, err := fixture.server.makeDirectPlan(ctx, fixture.principal, request{Size: fixture.entry.Size, GrantFormat: directGrantFormat}, nil, fixture.entry, false)
			if err == nil || !reflect.DeepEqual(plan, directPlan{}) || fixture.issued.Load() != 0 {
				t.Fatalf("failed batch leaked plan or fell back: plan=%+v err=%v scalar=%d", plan, err, fixture.issued.Load())
			}
		})
	}
}

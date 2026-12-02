package files

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

// The source returns owned slices and can change after its first observation.
// It models registry publication, not a distributed authorization barrier.
type directGrantMembersSource struct {
	mu            sync.Mutex
	members       []clusterstore.Member
	dropAfterRead bool
	reads         int
	issues        int
	issueErr      error
}

func (s *directGrantMembersSource) load() []clusterstore.Member {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	members := append([]clusterstore.Member(nil), s.members...)
	if s.dropAfterRead {
		s.members = nil
	}
	return members
}

func (s *directGrantMembersSource) counts() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads, s.issues
}

func newDirectGrantMembersFixture(t *testing.T) (*directFixture, *directGrantMembersSource, clusterstore.Record) {
	t.Helper()
	source := &directGrantMembersSource{}
	f := newDirectFixtureConfigs(t, false, func(cfg *ServerConfig) {
		authority := cfg.Authority
		cfg.IssueBatch = func(ctx context.Context, origin string, grants []cluster.Grant) ([]cluster.Credentials, error) {
			source.mu.Lock()
			source.issues++
			issueErr := source.issueErr
			source.mu.Unlock()
			if issueErr != nil {
				return nil, issueErr
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if origin != "writer" {
				return nil, errors.New("wrong grant origin")
			}
			credentials := make([]cluster.Credentials, len(grants))
			for i, grant := range grants {
				var err error
				credentials[i], err = authority.Issue("writer", grant)
				if err != nil {
					return nil, err
				}
			}
			return credentials, nil
		}
	}, func(cfg *clusterstore.Config) {
		source.members = cfg.Nodes()
		cfg.Nodes = source.load
	}, "raw")
	body := []byte("request-local member snapshot")
	descriptor, err := clusterdata.NewDescriptor(chunk.Hash(body), int64(len(body)), "raw", body)
	if err != nil {
		t.Fatal(err)
	}
	record := clusterstore.Record{Version: 1, Descriptor: descriptor}
	source.mu.Lock()
	for _, member := range source.members {
		record.Replicas = append(record.Replicas, clusterstore.Replica{NodeID: member.NodeID, StorageIncarnation: member.StorageIncarnation})
	}
	source.reads, source.issues = 0, 0
	source.mu.Unlock()
	return f, source, record
}

func TestDirectGrantsMembersOneSnapshotPreservesExactScope(t *testing.T) {
	f, source, record := newDirectGrantMembersFixture(t)
	source.mu.Lock()
	members := append([]clusterstore.Member(nil), source.members...)
	source.dropAfterRead = true
	source.mu.Unlock()
	expires := time.Now().Add(time.Minute).UTC()
	got, err := f.server.grants(t.Context(), cluster.Principal{ID: "writer", AccessKeyID: "writer"}, record, clusterdata.Write, "plan", "upload", "attempt", expires)
	if err != nil || len(got) != clusterstore.Replicas {
		t.Fatalf("RF3 grants=%d err=%v", len(got), err)
	}
	if reads, issues := source.counts(); reads != 1 || issues != 1 {
		t.Fatalf("members reads=%d issuer calls=%d, want 1/1", reads, issues)
	}
	for i, grant := range got {
		wantTransfer := clusterdata.Transfer{Descriptor: record.Descriptor, NodeID: record.Replicas[i].NodeID, StorageIncarnation: record.Replicas[i].StorageIncarnation, UploadID: "upload", AttemptID: "attempt"}
		if grant.Transfer != wantTransfer || grant.Node.NodeID != members[i].NodeID || !reflect.DeepEqual(grant.Node.Endpoints, members[i].Endpoints) {
			t.Fatalf("grant %d changed node/transfer: %+v", i, grant)
		}
		claims, _, err := f.server.cfg.Authority.VerifyCredentials(grant.Credentials.AccessKeyID, grant.Credentials.SecurityToken, grant.Node.NodeID)
		if err != nil {
			t.Fatal(err)
		}
		want := cluster.Grant{NamespaceID: f.server.cfg.NamespaceID, TargetNodeID: wantTransfer.NodeID, StorageIncarnation: wantTransfer.StorageIncarnation, Operation: "write", VolumeID: f.server.cfg.FileSystem.VolumeID(), PlanID: "plan", UploadID: "upload", AttemptID: "attempt", Objects: []cluster.ObjectScope{clusterdata.TransferObject(wantTransfer)}, Expires: expires}
		if !reflect.DeepEqual(claims.Grant, want) {
			t.Fatalf("grant %d lost exact scope: got=%+v want=%+v", i, claims.Grant, want)
		}
	}
}

func TestDirectGrantsMembersRefreshAndRejectUnavailableWriter(t *testing.T) {
	for _, change := range []string{"removed", "unknown", "unhealthy", "incarnation"} {
		t.Run(change, func(t *testing.T) {
			f, source, record := newDirectGrantMembersFixture(t)
			principal := cluster.Principal{ID: "writer", AccessKeyID: "writer"}
			issue := func() ([]dataGrant, error) {
				return f.server.grants(t.Context(), principal, record, clusterdata.Write, "plan", "upload", "attempt", time.Now().Add(time.Minute))
			}
			if got, err := issue(); err != nil || len(got) != clusterstore.Replicas {
				t.Fatalf("initial grants=%d err=%v", len(got), err)
			}
			source.mu.Lock()
			healthy := append([]clusterstore.Member(nil), source.members...)
			source.members = append([]clusterstore.Member(nil), healthy...)
			switch change {
			case "removed":
				source.members = source.members[1:]
			case "unknown":
				source.members[0].NodeID = "unrecorded-node"
			case "unhealthy":
				source.members[0].Healthy = false
			case "incarnation":
				source.members[0].StorageIncarnation = "replacement-disk"
			}
			source.mu.Unlock()
			if got, err := issue(); err == nil || got != nil {
				t.Fatalf("%s member returned partial/stale write grants: %+v err=%v", change, got, err)
			}
			if reads, issues := source.counts(); reads != 2 || issues != 1 {
				t.Fatalf("after %s: reads=%d issues=%d, want 2/1", change, reads, issues)
			}
			source.mu.Lock()
			source.members = healthy
			source.members[0].Endpoints = []string{"http://127.0.0.1:2"}
			source.mu.Unlock()
			got, err := issue()
			if err != nil || len(got) != clusterstore.Replicas || !reflect.DeepEqual(got[0].Node.Endpoints, []string{"http://127.0.0.1:2"}) {
				t.Fatalf("restored membership was not reread: %+v err=%v", got, err)
			}
			if reads, issues := source.counts(); reads != 3 || issues != 2 {
				t.Fatalf("after restore: reads=%d issues=%d, want 3/2", reads, issues)
			}
		})
	}
}

func TestDirectGrantsMembersReadSurvivorsAndIssuerFailure(t *testing.T) {
	f, source, record := newDirectGrantMembersFixture(t)
	principal := cluster.Principal{ID: "writer", AccessKeyID: "writer"}
	source.mu.Lock()
	source.members[0].Healthy = false
	source.mu.Unlock()
	got, err := f.server.grants(t.Context(), principal, record, clusterdata.Read, "version", "", "", time.Now().Add(time.Minute))
	if err != nil || len(got) != 2 || got[0].Node.NodeID != record.Replicas[1].NodeID || got[1].Node.NodeID != record.Replicas[2].NodeID {
		t.Fatalf("surviving read replicas changed: %+v err=%v", got, err)
	}
	if reads, issues := source.counts(); reads != 1 || issues != 1 {
		t.Fatalf("read: members reads=%d issues=%d, want 1/1", reads, issues)
	}
	refused := errors.New("issuer refused exact grant")
	source.mu.Lock()
	source.members[0].Healthy = true
	source.issueErr = refused
	source.mu.Unlock()
	got, err = f.server.grants(t.Context(), principal, record, clusterdata.Write, "plan", "upload", "attempt", time.Now().Add(time.Minute))
	if !errors.Is(err, refused) || got != nil {
		t.Fatalf("issuer failure changed: %+v err=%v", got, err)
	}
	if reads, issues := source.counts(); reads != 2 || issues != 2 {
		t.Fatalf("failure: members reads=%d issues=%d, want 2/2", reads, issues)
	}
}

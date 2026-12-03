package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// A caller-constructed DTO must be bounded before nested parsing or RPC.
// Each individual raw value fits, while their aggregate exceeds the limit.
func TestHashiCorpWholeTransitionInputLimits(t *testing.T) {
	large := make([]byte, MaxHashiCorpInitializationTransitionProofBytes/2+1)
	artifacts := HashiCorpInitializationTransitionArtifacts{AuthorityMigration: large, TargetManifest: large}
	proof := HashiCorpInitializationTransitionProofSet{Version: 1, AuthorityService: "meta", RolloutMigrationID: strings.Repeat("a", 32), TargetDigest: strings.Repeat("0", 64), SourceImageSHA256: strings.Repeat("0", 64), LeaderNodeID: "node", LeaderTerm: 1, InitialLeaderRaw: json.RawMessage(`{}`), FinalLeaderRaw: json.RawMessage(`{}`), Members: []HashiCorpInitializationTransitionProofMember{{NodeID: "node", Attempts: 1}}, Artifacts: artifacts}
	if raw, err := MarshalHashiCorpInitializationTransitionProofSet(proof); !errors.Is(err, raftstore.ErrObservationLimit) || raw != nil {
		t.Fatalf("aggregate marshal must reject before parsing: %v", err)
	}
	if err := ValidateHashiCorpInitializationTransitionProofSet(proof, nil); !errors.Is(err, raftstore.ErrObservationLimit) {
		t.Fatalf("aggregate validator must reject before source parsing: %v", err)
	}
	spec := HashiCorpInitializationTransitionSpec{Version: 1, AuthorityService: "meta", RolloutMigrationID: strings.Repeat("a", 32), SourceImage: []byte("invalid-unparsed-source"), LeaderNodeID: "node", Artifacts: artifacts,
		AuthorityDirectories: map[string]string{"node": "/srv/compactfs-xfs/disk2/unopened-whole-transition-root"}, Endpoints: map[string]string{"node": "http://127.0.0.1:1"},
		RPC: cluster.RPCClientConfig{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "unused", SecretAccessKey: strings.Repeat("x", 32)}, Limits: raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}}
	if got, err := CollectHashiCorpInitializationTransition(t.Context(), spec); !errors.Is(err, raftstore.ErrObservationLimit) || !reflect.DeepEqual(got, HashiCorpInitializationTransitionProofSet{}) {
		t.Fatalf("aggregate collector must return zero before source parsing or RPC: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := CollectHashiCorpInitializationTransition(ctx, spec); !errors.Is(err, context.Canceled) || !reflect.DeepEqual(got, HashiCorpInitializationTransitionProofSet{}) {
		t.Fatalf("canceled collector returned evidence: %v", err)
	}
	if got, err := CollectHashiCorpInitializationTransition(nil, spec); err == nil || !reflect.DeepEqual(got, HashiCorpInitializationTransitionProofSet{}) {
		t.Fatalf("nil-context collector returned evidence: %v", err)
	}
}

// Positive proof sets come only from this source's authenticated actual
// Meta/Auth product runs. Mutations are rehashed at the outer envelope so a
// valid self digest cannot hide an invalid original artifact or member anchor.
func TestHashiCorpWholeTransitionArtifacts(t *testing.T) {
	root := os.Getenv(initializationTransitionArtifactRootEnv)
	if root == "" {
		t.Skip("actual Meta/Auth whole-transition artifacts are opt-in")
	}
	var manifest struct {
		Version  uint32 `json:"version"`
		MetaRoot string `json:"meta_root"`
		AuthRoot string `json:"auth_root"`
	}
	initializationTransitionArtifactDecode(t, filepath.Join(root, "initialization-transition-artifacts.json"), 64<<10, &manifest)
	if manifest.Version != 1 || manifest.MetaRoot == manifest.AuthRoot {
		t.Fatal("invalid actual product manifest")
	}
	for _, service := range []struct{ name, root, source string }{{"meta", manifest.MetaRoot, "captured-source-image.bin"}, {"auth", manifest.AuthRoot, "source-image.bin"}} {
		t.Run(service.name, func(t *testing.T) {
			raw := initializationTransitionArtifactRead(t, filepath.Join(service.root, "whole-initialization-transition-proof.json"), MaxHashiCorpInitializationTransitionProofBytes)
			source := initializationTransitionArtifactRead(t, filepath.Join(service.root, service.source), MaxProductInitializationSourceImageBytes)
			proof, err := DecodeHashiCorpInitializationTransitionProofSet(raw)
			if err != nil {
				t.Fatal(err)
			}
			if err := ValidateHashiCorpInitializationTransitionProofSet(proof, source); err != nil {
				t.Fatal(err)
			}
			if proof.AuthorityService != service.name || len(proof.Members) != 3 {
				t.Fatalf("wrong actual whole proof: %s %d", proof.AuthorityService, len(proof.Members))
			}
			if bytes.Contains(raw, []byte(`"source_image":`)) || bytes.Contains(raw, []byte("secret_access_key")) {
				t.Fatal("proof discloses source/credentials")
			}
			t.Logf("actual authenticated whole proof service=%s bytes=%d sha256=%s members=%d", service.name, len(raw), nativeVerificationSHA(raw), len(proof.Members))
			clone := func() HashiCorpInitializationTransitionProofSet {
				var p HashiCorpInitializationTransitionProofSet
				if err := json.Unmarshal(raw, &p); err != nil {
					t.Fatal(err)
				}
				return p
			}
			tests := []struct {
				name   string
				mutate func(*HashiCorpInitializationTransitionProofSet)
			}{
				{"service", func(p *HashiCorpInitializationTransitionProofSet) {
					if p.AuthorityService == "meta" {
						p.AuthorityService = "auth"
					} else {
						p.AuthorityService = "meta"
					}
				}},
				{"source", func(p *HashiCorpInitializationTransitionProofSet) { p.SourceImageSHA256 = strings.Repeat("0", 64) }},
				{"target", func(p *HashiCorpInitializationTransitionProofSet) { p.TargetDigest = strings.Repeat("0", 64) }},
				{"leader-term", func(p *HashiCorpInitializationTransitionProofSet) { p.LeaderTerm++ }},
				{"zero-member-attempts", func(p *HashiCorpInitializationTransitionProofSet) { p.Members[0].Attempts = 0 }},
				{"excess-member-attempts", func(p *HashiCorpInitializationTransitionProofSet) {
					p.Members[0].Attempts = HashiCorpInitializationTransitionMaxMemberAttempts + 1
				}},
				{"missing-member", func(p *HashiCorpInitializationTransitionProofSet) { p.Members = p.Members[:len(p.Members)-1] }},
				{"duplicate-member", func(p *HashiCorpInitializationTransitionProofSet) { p.Members[1] = p.Members[0] }},
				{"member-id", func(p *HashiCorpInitializationTransitionProofSet) { p.Members[0].NodeID += "-foreign" }},
				{"member-foreign-leader-anchor", func(p *HashiCorpInitializationTransitionProofSet) {
					var m HashiCorpMemberInitializationTransitionCapture
					if err := json.Unmarshal(p.Members[0].Raw, &m); err != nil {
						t.Fatal(err)
					}
					m.Member.LeaderEvidenceSHA256 = strings.Repeat("0", 64)
					p.Members[0].Raw = initializationTransitionArtifactSealMember(t, &m)
					p.Members[0].SHA256 = nativeVerificationSHA(p.Members[0].Raw)
				}},
				{"member-foreign-seed-state", func(p *HashiCorpInitializationTransitionProofSet) {
					var m HashiCorpMemberInitializationTransitionCapture
					if err := json.Unmarshal(p.Members[0].Raw, &m); err != nil {
						t.Fatal(err)
					}
					m.Member.Binding.SeedStateSHA256 = strings.Repeat("0", 64)
					p.Members[0].Raw = initializationTransitionArtifactSealMember(t, &m)
					p.Members[0].SHA256 = nativeVerificationSHA(p.Members[0].Raw)
				}},
				{"member-foreign-seed-tree", func(p *HashiCorpInitializationTransitionProofSet) {
					var m HashiCorpMemberInitializationTransitionCapture
					if err := json.Unmarshal(p.Members[0].Raw, &m); err != nil {
						t.Fatal(err)
					}
					m.SeedTree.SHA256 = strings.Repeat("0", 64)
					p.Members[0].Raw = initializationTransitionArtifactSealMember(t, &m)
					p.Members[0].SHA256 = nativeVerificationSHA(p.Members[0].Raw)
				}},
				{"leader-foreign-rollout", func(p *HashiCorpInitializationTransitionProofSet) {
					var m ProductInitializationTransitionCapture
					if err := json.Unmarshal(p.InitialLeaderRaw, &m); err != nil {
						t.Fatal(err)
					}
					m.Product.Capture.Binding.RolloutMigrationID = strings.Repeat("0", 32)
					p.InitialLeaderRaw = initializationTransitionArtifactSealLeader(t, &m)
				}},
				{"missing-seed", func(p *HashiCorpInitializationTransitionProofSet) { p.Artifacts.SeedInventory = nil }},
				{"missing-completed-inventory", func(p *HashiCorpInitializationTransitionProofSet) { p.Artifacts.CompletedInventory = nil }},
				{"missing-bundle", func(p *HashiCorpInitializationTransitionProofSet) { p.Artifacts.RestoreBundle = nil }},
				{"missing-origin", func(p *HashiCorpInitializationTransitionProofSet) {
					id := p.Members[0].NodeID
					m := p.Artifacts.Members[id]
					m.ServingHistoryOrigin = nil
					p.Artifacts.Members[id] = m
				}},
				{"missing-identity", func(p *HashiCorpInitializationTransitionProofSet) {
					id := p.Members[0].NodeID
					m := p.Artifacts.Members[id]
					m.EngineIdentity = nil
					p.Artifacts.Members[id] = m
				}},
				{"missing-bootstrap", func(p *HashiCorpInitializationTransitionProofSet) {
					id := p.Members[0].NodeID
					m := p.Artifacts.Members[id]
					m.BootstrapState = nil
					p.Artifacts.Members[id] = m
				}},
				{"missing-complete", func(p *HashiCorpInitializationTransitionProofSet) {
					m := p.Artifacts.Members[p.LeaderNodeID]
					m.Complete = nil
					p.Artifacts.Members[p.LeaderNodeID] = m
				}},
				{"extra-artifact-member", func(p *HashiCorpInitializationTransitionProofSet) {
					p.Artifacts.Members["foreign"] = p.Artifacts.Members[p.Members[0].NodeID]
				}},
			}
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					p := clone()
					tc.mutate(&p)
					p.SHA256 = ""
					unsigned, err := json.Marshal(p)
					if err != nil {
						t.Fatal(err)
					}
					p.SHA256 = nativeVerificationSHA(unsigned)
					bad, err := json.Marshal(p)
					if err != nil {
						t.Fatal(err)
					}
					got, err := DecodeHashiCorpInitializationTransitionProofSet(bad)
					if err == nil || !reflect.DeepEqual(got, HashiCorpInitializationTransitionProofSet{}) {
						t.Fatal("accepted rehashed foreign/partial proof")
					}
				})
			}
			t.Run("different-retained-source", func(t *testing.T) {
				wrong := append([]byte(nil), source...)
				wrong[len(wrong)-1] ^= 1
				if err := ValidateHashiCorpInitializationTransitionProofSet(proof, wrong); err == nil {
					t.Fatal("accepted different original source bytes")
				}
			})
			t.Run("trailing", func(t *testing.T) {
				if got, err := DecodeHashiCorpInitializationTransitionProofSet(append(append([]byte(nil), raw...), []byte(" {}")...)); err == nil || !reflect.DeepEqual(got, HashiCorpInitializationTransitionProofSet{}) {
					t.Fatal("accepted trailing proof")
				}
			})
		})
	}
}

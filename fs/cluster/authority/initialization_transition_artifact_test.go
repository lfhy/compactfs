package authority

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const initializationTransitionArtifactRootEnv = "COMPACTFS_INITIALIZATION_TRANSITION_ARTIFACT_ROOT"

// Only actual completed product runs supply positive fixtures. This test does
// not start products, rewrite their evidence, or grant serving permission.
func TestInitializationTransitionArtifacts(t *testing.T) {
	root := os.Getenv(initializationTransitionArtifactRootEnv)
	if root == "" {
		t.Skip("actual Meta/Auth transition artifacts are opt-in")
	}
	var manifest struct {
		Version  uint32 `json:"version"`
		MetaRoot string `json:"meta_root"`
		AuthRoot string `json:"auth_root"`
	}
	initializationTransitionArtifactDecode(t, filepath.Join(root, "initialization-transition-artifacts.json"), 64<<10, &manifest)
	if manifest.Version != 1 || manifest.MetaRoot == manifest.AuthRoot {
		t.Fatal("invalid actual-product artifact root manifest")
	}
	for _, service := range []struct{ name, root, source, leader string }{
		{"meta", manifest.MetaRoot, "captured-source-image.bin", "product-initialization-transition.json"},
		{"auth", manifest.AuthRoot, "source-image.bin", "actual-held-auth-initialization-transition.json"},
	} {
		t.Run(service.name, func(t *testing.T) {
			if !filepath.IsAbs(service.root) {
				t.Fatal("actual product artifact root must be absolute")
			}
			targetPath := filepath.Join(service.root, service.name+"-1", "hashicorp-target.json")
			if service.name == "meta" {
				targetPath = filepath.Join(service.root, "meta-1", "authority", "hashicorp-target.json")
			}
			targetRaw := initializationTransitionArtifactRead(t, targetPath, 128<<10)
			var target HashiCorpTargetManifest
			if err := decodeHashiCorpObservedJSON(targetRaw, &target); err != nil {
				t.Fatal(err)
			}
			if err := ValidateHashiCorpTargetManifest(target); err != nil {
				t.Fatal(err)
			}
			var seed HashiCorpAuthoritySeedInventory
			initializationTransitionArtifactDecode(t, filepath.Join(service.root, "seed-inventory.json"), 64<<20, &seed)
			if err := ValidateHashiCorpAuthoritySeedInventory(target, seed); err != nil {
				t.Fatal(err)
			}
			seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
			if err != nil {
				t.Fatal(err)
			}
			sourceRaw := initializationTransitionArtifactRead(t, filepath.Join(service.root, service.source), MaxProductInitializationSourceImageBytes)
			source, err := DecodeAuthoritySnapshotImage(sourceRaw)
			if err != nil || source.Fence != nil || source.FenceControl != nil {
				t.Fatalf("actual original source is not pre-control: %v", err)
			}
			sourceSHA := AuthoritySnapshotImageSHA256(sourceRaw)
			leaderRaw := initializationTransitionArtifactRead(t, filepath.Join(service.root, service.leader), MaxProductInitializationCaptureJSONBytes)
			leader, err := DecodeProductInitializationTransitionCapture(leaderRaw)
			if err != nil {
				t.Fatalf("actual leader positive: %v", err)
			}
			checkLeader := func(p ProductInitializationTransitionCapture) error {
				c := p.Product.Capture
				if c.AuthorityService != service.name || c.Binding.TargetDigest != target.TargetDigest || c.Binding.SeedInventorySHA256 != seedSHA || c.Durable.Native.SourceImageSHA256 != sourceSHA || c.Durable.Native.SourceLast != source.Last || p.SeedHistory.SourceImageSHA256 != sourceSHA {
					return errors.New("leader differs from actual source/target/seed inventory")
				}
				if err := initializationTransitionArtifactSeedBinding(c.Owner.NodeID, p.SeedHistory, p.SeedTree.ID, p.SeedTree.Files, p.SeedTree.Bytes, p.SeedTree.SHA256, target, seed); err != nil {
					return err
				}
				return initializationTransitionArtifactDomainSource(c.Durable.Native.Domains, source)
			}
			if err := checkLeader(leader); err != nil {
				t.Fatal(err)
			}
			t.Logf("actual leader artifact service=%s bytes=%d sha256=%s node=%s", service.name, len(leaderRaw), nativeVerificationSHA(leaderRaw), leader.Product.Capture.Owner.NodeID)
			initializationTransitionArtifactLeaderNegatives(t, leader, checkLeader)
			checkMember := func(p HashiCorpMemberInitializationTransitionCapture) error {
				m, c := p.Member, leader.Product.Capture
				if m.AuthorityService != service.name || m.Binding.TargetDigest != target.TargetDigest || m.Binding.SeedInventorySHA256 != seedSHA || m.SourceImageSHA256 != sourceSHA || m.SourceLast != source.Last || p.SeedHistory.SourceImageSHA256 != sourceSHA || m.LeaderNodeID != c.Owner.NodeID || m.LeaderTerm != c.Owner.Term || m.LeaderEvidenceSHA256 != nativeVerificationSHA(leaderRaw) || !reflect.DeepEqual(m.ExpectedApplication, c.Durable.Native.Application) || !sameMemberSharedApplication(m.Application, c.Durable.Native.Application) || p.TailEntries != leader.Product.TailEntries || !reflect.DeepEqual(p.Domains, leader.Product.Domains) {
					return errors.New("member differs from actual source/target/original whole leader raw anchor/effects")
				}
				if err := initializationTransitionArtifactSeedBinding(m.ExpectedNodeID, p.SeedHistory, p.SeedTree.ID, p.SeedTree.Files, p.SeedTree.Bytes, p.SeedTree.SHA256, target, seed); err != nil {
					return err
				}
				return initializationTransitionArtifactDomainSource(m.Domains, source)
			}
			for _, member := range target.Members {
				raw := initializationTransitionArtifactRead(t, filepath.Join(service.root, "member-initialization-transition-"+member.NodeID+".json"), MaxProductInitializationCaptureJSONBytes)
				proof, err := DecodeHashiCorpMemberInitializationTransitionCapture(raw)
				if err != nil || proof.Member.ExpectedNodeID != member.NodeID {
					t.Fatalf("actual member positive %s: %v", member.NodeID, err)
				}
				if err := checkMember(proof); err != nil {
					t.Fatalf("actual member binding %s: %v", member.NodeID, err)
				}
				t.Logf("actual member artifact node=%s bytes=%d sha256=%s localOnly=%t", member.NodeID, len(raw), nativeVerificationSHA(raw), proof.Member.LocalOnly)
				if member.NodeID == target.Members[0].NodeID {
					initializationTransitionArtifactMemberNegatives(t, proof, checkMember)
				}
			}
			if service.name == "meta" {
				rpcRaw := initializationTransitionArtifactRead(t, filepath.Join(service.root, "product-initialization-transition-rpc.json"), MaxProductInitializationCaptureJSONBytes)
				rpc, err := DecodeProductInitializationTransitionCapture(rpcRaw)
				if err != nil {
					t.Fatal(err)
				}
				if err := checkLeader(rpc); err != nil {
					t.Fatal(err)
				}
				var metadata HashiCorpMemberStateCaptureRequest
				initializationTransitionArtifactDecode(t, filepath.Join(service.root, "member-initialization-transition-request.json"), 64<<10, &metadata)
				if metadata.Version != HashiCorpMemberStateCaptureVersion || metadata.Base.SourceImage != nil || metadata.ExpectedNodeID == "" || metadata.LeaderEvidenceSHA256 != nativeVerificationSHA(leaderRaw) {
					t.Fatal("actual CLI metadata does not bind original joint leader")
				}
				known := false
				for _, m := range target.Members {
					known = known || m.NodeID == metadata.ExpectedNodeID
				}
				if !known {
					t.Fatal("actual CLI metadata names an unknown member")
				}
				cliRaw := initializationTransitionArtifactRead(t, filepath.Join(service.root, "member-initialization-transition-"+metadata.ExpectedNodeID+"-cli.json"), MaxProductInitializationCaptureJSONBytes)
				cli, err := DecodeHashiCorpMemberInitializationTransitionCapture(cliRaw)
				if err != nil {
					t.Fatal(err)
				}
				if err := checkMember(cli); err != nil {
					t.Fatal(err)
				}
				if cli.Member.RaftBefore.State != "Follower" {
					t.Fatal("actual joint member CLI evidence lost follower scope")
				}
			}
		})
	}
}

func initializationTransitionArtifactRead(t *testing.T, path string, limit int) []byte {
	t.Helper()
	if !filepath.IsAbs(path) {
		t.Fatal("artifact path must be absolute")
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		t.Fatal(err)
	}
	raw, err := readHashiCorpRegularFile(path, int64(limit))
	if err != nil {
		t.Fatalf("read actual product artifact %s: %v", path, err)
	}
	return raw
}

func initializationTransitionArtifactDecode(t *testing.T, path string, limit int, out any) {
	t.Helper()
	if err := decodeHashiCorpObservedJSON(initializationTransitionArtifactRead(t, path, limit), out); err != nil {
		t.Fatalf("strict actual artifact %s: %v", path, err)
	}
}

func initializationTransitionArtifactSeedBinding(node string, history HashiCorpSeedHistory, id string, files, size uint64, digest string, target HashiCorpTargetManifest, seed HashiCorpAuthoritySeedInventory) error {
	configured, local := false, false
	for _, m := range target.Members {
		configured = configured || m.NodeID == history.SeedProducerNodeID && m.PeerNodeID == history.SeedProducerPeerNodeID
		local = local || m.NodeID == node
	}
	if !configured || !local || id != history.SeedID || files != 2 {
		return errors.New("actual target producer/member/seed tree identity differs")
	}
	for _, original := range seed.Members {
		if original.NodeID == node {
			if files != original.SnapshotFiles || size != original.SnapshotBytes || digest != original.SnapshotsSHA256 {
				return errors.New("actual original member snapshot inventory differs")
			}
			return nil
		}
	}
	return errors.New("actual original seed inventory omits member")
}

func initializationTransitionArtifactDomainSource(domains []NativeDomainVerification, source AuthoritySnapshotImage) error {
	if len(domains) != len(source.DomainApplied) {
		return errors.New("actual source domain count differs")
	}
	for _, d := range domains {
		if applied, ok := source.DomainApplied[d.Domain]; !ok || d.SourceApplied != applied {
			return errors.New("actual source domain watermark differs")
		}
	}
	return nil
}

func initializationTransitionArtifactClone[T any](t *testing.T, in T) T {
	t.Helper()
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func initializationTransitionArtifactSeal(t *testing.T, value any, digest *string) []byte {
	t.Helper()
	*digest = ""
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	*digest = nativeVerificationSHA(raw)
	raw, err = json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func initializationTransitionArtifactSealLeader(t *testing.T, p *ProductInitializationTransitionCapture) []byte {
	t.Helper()
	initializationTransitionArtifactSeal(t, &p.Product.Capture.Durable.Native, &p.Product.Capture.Durable.Native.SHA256)
	initializationTransitionArtifactSeal(t, &p.Product.Capture.Durable, &p.Product.Capture.Durable.SHA256)
	initializationTransitionArtifactSeal(t, &p.Product.Capture, &p.Product.Capture.SHA256)
	initializationTransitionArtifactSeal(t, &p.Product, &p.Product.SHA256)
	return initializationTransitionArtifactSeal(t, p, &p.SHA256)
}

func initializationTransitionArtifactSealMember(t *testing.T, p *HashiCorpMemberInitializationTransitionCapture) []byte {
	t.Helper()
	initializationTransitionArtifactSeal(t, &p.Member, &p.Member.SHA256)
	return initializationTransitionArtifactSeal(t, p, &p.SHA256)
}

func initializationTransitionArtifactLeaderNegatives(t *testing.T, positive ProductInitializationTransitionCapture, external func(ProductInitializationTransitionCapture) error) {
	t.Helper()
	mutations := []struct {
		name   string
		mutate func(*ProductInitializationTransitionCapture)
	}{
		{"outer-version", func(p *ProductInitializationTransitionCapture) { p.Version++ }},
		{"nested-version", func(p *ProductInitializationTransitionCapture) { p.Product.Version++ }},
		{"tree-version", func(p *ProductInitializationTransitionCapture) { p.SeedTree.Version++ }},
		{"tree-id", func(p *ProductInitializationTransitionCapture) { p.SeedTree.ID += "-foreign" }},
		{"tree-files", func(p *ProductInitializationTransitionCapture) { p.SeedTree.Files++ }},
		{"tree-empty-bytes", func(p *ProductInitializationTransitionCapture) { p.SeedTree.Bytes = 0 }},
		{"history-seed-index", func(p *ProductInitializationTransitionCapture) { p.SeedHistory.SeedIndex++ }},
		{"history-seed-term", func(p *ProductInitializationTransitionCapture) { p.SeedHistory.SeedTerm++ }},
		{"history-through", func(p *ProductInitializationTransitionCapture) { p.SeedHistory.Through++ }},
		{"history-count", func(p *ProductInitializationTransitionCapture) { p.SeedHistory.LogCount++ }},
		{"history-source", func(p *ProductInitializationTransitionCapture) {
			p.SeedHistory.SourceImageSHA256 = strings.Repeat("0", 64)
		}},
		{"control-log-matched", func(p *ProductInitializationTransitionCapture) { p.Product.Capture.Durable.ControlLogMatched = true }},
		{"tail-count", func(p *ProductInitializationTransitionCapture) { p.Product.TailEntries++ }},
		{"domain-kind", func(p *ProductInitializationTransitionCapture) { p.Product.Domains[0].Kind = "business_write" }},
		{"duplicate-domain", func(p *ProductInitializationTransitionCapture) {
			p.Product.Domains = append(p.Product.Domains, p.Product.Domains[0])
		}},
		{"owner-milestone", func(p *ProductInitializationTransitionCapture) {
			p.Product.Capture.Owner.AuthBootstrapped = !p.Product.Capture.Owner.AuthBootstrapped
		}},
		{"held-attempted", func(p *ProductInitializationTransitionCapture) {
			h := p.Product.Capture.Binding.ServingHistory
			h.AuthorizationAttempted = true
			h.AuthorizationSHA256 = strings.Repeat("a", 64)
			p.Product.Capture.Records += 2
		}},
		{"held-granted", func(p *ProductInitializationTransitionCapture) {
			h := p.Product.Capture.Binding.ServingHistory
			h.AuthorizationAttempted = true
			h.Granted = true
			h.AuthorizationSHA256 = strings.Repeat("a", 64)
			p.Product.Capture.Records += 4
		}},
		{"legacy-untracked", func(p *ProductInitializationTransitionCapture) {
			p.Product.Capture.Binding.ServingHistory = nil
			p.Product.Capture.Version = ProductInitializationCaptureVersion
			p.Product.Capture.Records -= 6
		}},
	}
	for _, tc := range mutations {
		t.Run("leader-rehashed-"+tc.name, func(t *testing.T) {
			p := initializationTransitionArtifactClone(t, positive)
			tc.mutate(&p)
			raw := initializationTransitionArtifactSealLeader(t, &p)
			out, err := DecodeProductInitializationTransitionCapture(raw)
			if err == nil || !reflect.DeepEqual(out, ProductInitializationTransitionCapture{}) {
				t.Fatalf("semantic corruption accepted after every nested digest was recomputed: %s", tc.name)
			}
		})
	}
	original, err := json.Marshal(positive)
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string][]byte{
		"unknown-signature-field": append([]byte(`{"signature":"not-a-signature",`), original[1:]...),
		"duplicate-version":       append([]byte(`{"version":1,`), original[1:]...),
		"trailing-object":         append(append([]byte(nil), original...), []byte(`{}`)...),
	} {
		t.Run("leader-envelope-"+name, func(t *testing.T) {
			out, err := DecodeProductInitializationTransitionCapture(raw)
			if err == nil || !reflect.DeepEqual(out, ProductInitializationTransitionCapture{}) {
				t.Fatal("non-strict leader envelope accepted")
			}
		})
	}
	t.Run("leader-digest-corruption", func(t *testing.T) {
		p := initializationTransitionArtifactClone(t, positive)
		p.SHA256 = strings.Repeat("0", 64)
		raw, _ := json.Marshal(p)
		out, err := DecodeProductInitializationTransitionCapture(raw)
		if err == nil || !reflect.DeepEqual(out, ProductInitializationTransitionCapture{}) {
			t.Fatal("invalid integrity digest accepted; no cryptographic signature is claimed")
		}
	})
	for _, tc := range []struct {
		name   string
		mutate func(*ProductInitializationTransitionCapture)
	}{
		{"original-tree-raw-sha", func(p *ProductInitializationTransitionCapture) { p.SeedTree.SHA256 = strings.Repeat("0", 64) }},
		{"configured-producer", func(p *ProductInitializationTransitionCapture) {
			p.SeedHistory.SeedProducerNodeID = "foreign-node"
			p.SeedHistory.SeedProducerPeerNodeID = "raft:foreign-node"
		}},
		{"actual-target", func(p *ProductInitializationTransitionCapture) {
			p.Product.Capture.Binding.TargetDigest = strings.Repeat("0", 64)
		}},
	} {
		t.Run("leader-external-binding-"+tc.name, func(t *testing.T) {
			p := initializationTransitionArtifactClone(t, positive)
			tc.mutate(&p)
			raw := initializationTransitionArtifactSealLeader(t, &p)
			out, err := DecodeProductInitializationTransitionCapture(raw)
			if err != nil {
				return
			}
			if external(out) == nil {
				t.Fatal("rehashed DTO replaced actual source/target/inventory binding")
			}
		})
	}
}

func initializationTransitionArtifactMemberNegatives(t *testing.T, positive HashiCorpMemberInitializationTransitionCapture, external func(HashiCorpMemberInitializationTransitionCapture) error) {
	t.Helper()
	mutations := []struct {
		name   string
		mutate func(*HashiCorpMemberInitializationTransitionCapture)
	}{
		{"outer-version", func(p *HashiCorpMemberInitializationTransitionCapture) { p.Version++ }},
		{"nested-version", func(p *HashiCorpMemberInitializationTransitionCapture) { p.Member.Version++ }},
		{"local-only", func(p *HashiCorpMemberInitializationTransitionCapture) { p.Member.LocalOnly = false }},
		{"tree-id", func(p *HashiCorpMemberInitializationTransitionCapture) { p.SeedTree.ID += "-foreign" }},
		{"tree-files", func(p *HashiCorpMemberInitializationTransitionCapture) { p.SeedTree.Files++ }},
		{"history-through", func(p *HashiCorpMemberInitializationTransitionCapture) { p.SeedHistory.Through++ }},
		{"history-source", func(p *HashiCorpMemberInitializationTransitionCapture) {
			p.SeedHistory.SourceImageSHA256 = strings.Repeat("0", 64)
		}},
		{"tail-count", func(p *HashiCorpMemberInitializationTransitionCapture) { p.TailEntries++ }},
		{"domain-kind", func(p *HashiCorpMemberInitializationTransitionCapture) { p.Domains[0].Kind = "business_write" }},
		{"duplicate-domain", func(p *HashiCorpMemberInitializationTransitionCapture) { p.Domains = append(p.Domains, p.Domains[0]) }},
		{"domain-backend", func(p *HashiCorpMemberInitializationTransitionCapture) {
			p.Domains[0].BackendIdentitySHA256 = strings.Repeat("0", 64)
		}},
		{"fsm-index", func(p *HashiCorpMemberInitializationTransitionCapture) { p.Member.FSM.Index = 0 }},
		{"fsm-sequence", func(p *HashiCorpMemberInitializationTransitionCapture) { p.Member.FSM.Sequence++ }},
		{"frontier-drift", func(p *HashiCorpMemberInitializationTransitionCapture) { p.Member.RaftAfter.Last++ }},
		{"held-attempted", func(p *HashiCorpMemberInitializationTransitionCapture) {
			h := p.Member.Binding.ServingHistory
			h.AuthorizationAttempted = true
			h.AuthorizationSHA256 = strings.Repeat("a", 64)
			p.Member.Records += 2
		}},
		{"held-granted", func(p *HashiCorpMemberInitializationTransitionCapture) {
			h := p.Member.Binding.ServingHistory
			h.AuthorizationAttempted = true
			h.Granted = true
			h.AuthorizationSHA256 = strings.Repeat("a", 64)
			p.Member.Records += 4
		}},
		{"legacy-untracked", func(p *HashiCorpMemberInitializationTransitionCapture) {
			p.Member.Binding.ServingHistory = nil
			p.Member.Version = HashiCorpMemberStateCaptureVersion
		}},
	}
	for _, tc := range mutations {
		t.Run("member-rehashed-"+tc.name, func(t *testing.T) {
			p := initializationTransitionArtifactClone(t, positive)
			tc.mutate(&p)
			raw := initializationTransitionArtifactSealMember(t, &p)
			out, err := DecodeHashiCorpMemberInitializationTransitionCapture(raw)
			if err == nil || !reflect.DeepEqual(out, HashiCorpMemberInitializationTransitionCapture{}) {
				t.Fatalf("semantic member corruption accepted after nested rehash: %s", tc.name)
			}
		})
	}
	original, err := json.Marshal(positive)
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string][]byte{
		"unknown-signature-field": append([]byte(`{"signature":"not-a-signature",`), original[1:]...),
		"duplicate-version":       append([]byte(`{"version":1,`), original[1:]...),
		"trailing-object":         append(append([]byte(nil), original...), []byte(`{}`)...),
	} {
		t.Run("member-envelope-"+name, func(t *testing.T) {
			out, err := DecodeHashiCorpMemberInitializationTransitionCapture(raw)
			if err == nil || !reflect.DeepEqual(out, HashiCorpMemberInitializationTransitionCapture{}) {
				t.Fatal("non-strict member envelope accepted")
			}
		})
	}
	t.Run("member-digest-corruption", func(t *testing.T) {
		p := initializationTransitionArtifactClone(t, positive)
		p.SHA256 = strings.Repeat("0", 64)
		raw, _ := json.Marshal(p)
		out, err := DecodeHashiCorpMemberInitializationTransitionCapture(raw)
		if err == nil || !reflect.DeepEqual(out, HashiCorpMemberInitializationTransitionCapture{}) {
			t.Fatal("invalid member integrity digest accepted")
		}
	})
	for _, tc := range []struct {
		name   string
		mutate func(*HashiCorpMemberInitializationTransitionCapture)
	}{
		{"original-tree-raw-sha", func(p *HashiCorpMemberInitializationTransitionCapture) { p.SeedTree.SHA256 = strings.Repeat("0", 64) }},
		{"configured-producer", func(p *HashiCorpMemberInitializationTransitionCapture) {
			p.SeedHistory.SeedProducerNodeID = "foreign-node"
			p.SeedHistory.SeedProducerPeerNodeID = "raft:foreign-node"
		}},
		{"whole-leader-raw-anchor", func(p *HashiCorpMemberInitializationTransitionCapture) {
			p.Member.LeaderEvidenceSHA256 = strings.Repeat("0", 64)
		}},
		{"actual-target", func(p *HashiCorpMemberInitializationTransitionCapture) {
			p.Member.Binding.TargetDigest = strings.Repeat("0", 64)
		}},
	} {
		t.Run("member-external-binding-"+tc.name, func(t *testing.T) {
			p := initializationTransitionArtifactClone(t, positive)
			tc.mutate(&p)
			raw := initializationTransitionArtifactSealMember(t, &p)
			out, err := DecodeHashiCorpMemberInitializationTransitionCapture(raw)
			if err != nil {
				return
			}
			if external(out) == nil {
				t.Fatal("rehashed member replaced actual target/inventory/original leader binding")
			}
		})
	}
}

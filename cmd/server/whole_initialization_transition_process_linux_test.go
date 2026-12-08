//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// metaFirstStartCollectWholeInitializationTransition runs only inside the original
// real product fixture's pre-grant quiet window. It obtains authenticated
// responses itself; the old opaque operator proof/plan/grants remain separate.
func metaFirstStartCollectWholeInitializationTransition(t *testing.T, root string, ids []string, roots, states map[string]string, specs []metaFirstStartServingSpec, leader int, request cm.ProductInitializationCaptureRequest, expected cm.HashiCorpApplicationCut) {
	t.Helper()
	if len(ids) != 3 || len(specs) != len(ids) || leader < 0 || leader >= len(ids) || request.AuthorityService != "meta" {
		t.Fatal("whole transition requires the original real three-member meta fixture")
	}
	proofPath := filepath.Join(root, "whole-initialization-transition-proof.json")
	runtimePath := filepath.Join(root, "whole-initialization-transition-runtime.json")
	runtime := struct {
		Version          uint32    `json:"version"`
		Service          string    `json:"service"`
		LeaderNodeID     string    `json:"leader_node_id"`
		StartedAt        time.Time `json:"started_at"`
		FinishedAt       time.Time `json:"finished_at"`
		Status           string    `json:"status"`
		NegativeCases    []string  `json:"negative_cases"`
		PositiveAttempts uint64    `json:"positive_attempts"`
		RetryCodes       []string  `json:"retry_codes"`
		RetryDetails     []string  `json:"retry_details"`
		ProofSHA256      string    `json:"proof_sha256,omitempty"`
	}{Version: 1, Service: "meta", LeaderNodeID: ids[leader], StartedAt: time.Now().UTC(), Status: "failed"}
	defer func() {
		runtime.FinishedAt = time.Now().UTC()
		raw, err := json.Marshal(runtime)
		if err != nil {
			t.Errorf("marshal whole transition runtime: %v", err)
			return
		}
		metaFirstStartWriteWholeArtifact(t, runtimePath, raw)
	}()
	first := roots[ids[0]]
	source := metaFirstStartReadWholeArtifact(t, filepath.Join(root, "captured-source-image.bin"), cm.MaxProductInitializationSourceImageBytes, false)
	if !bytes.Equal(source, request.SourceImage) || cm.AuthoritySnapshotImageSHA256(source) != request.SourceImageSHA256 {
		t.Fatal("whole collector source differs from the original real seed image")
	}
	artifacts := cm.HashiCorpInitializationTransitionArtifacts{
		AuthorityMigration: metaFirstStartReadWholeArtifact(t, filepath.Join(first, "authority-migration.json"), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		TargetManifest:     metaFirstStartReadWholeArtifact(t, cm.HashiCorpTargetManifestPath(first), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		Receipt:            metaFirstStartReadWholeArtifact(t, cm.AuthorityConversionReceiptPath(first), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		SeedInventory:      metaFirstStartReadWholeArtifact(t, filepath.Join(root, "seed-inventory.json"), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		CompletedInventory: metaFirstStartReadWholeArtifact(t, cm.AuthorityConversionInventoryPath(first), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		RestoreBundle:      metaFirstStartReadWholeArtifact(t, filepath.Join(root, "restore-bundle.json"), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		ActivationHold:     metaFirstStartReadWholeArtifact(t, cm.HashiCorpFirstStartActivationHoldPath(first), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		ActivationRelease:  metaFirstStartReadWholeArtifact(t, cm.HashiCorpFirstStartActivationReleasePath(first), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		Members:            map[string]cm.HashiCorpInitializationTransitionMemberArtifacts{},
	}
	endpoints, directories := map[string]string{}, map[string]string{}
	initialHistory := map[string]cm.HashiCorpFirstStartServingHistory{}
	for index, id := range ids {
		directory := roots[id]
		endpoints[id], directories[id] = specs[index].Advertise, directory
		for path, want := range map[string][]byte{
			filepath.Join(directory, "authority-migration.json"):   artifacts.AuthorityMigration,
			cm.HashiCorpTargetManifestPath(directory):              artifacts.TargetManifest,
			cm.AuthorityConversionReceiptPath(directory):           artifacts.Receipt,
			cm.AuthorityConversionInventoryPath(directory):         artifacts.CompletedInventory,
			cm.HashiCorpFirstStartActivationHoldPath(directory):    artifacts.ActivationHold,
			cm.HashiCorpFirstStartActivationReleasePath(directory): artifacts.ActivationRelease,
		} {
			if !bytes.Equal(metaFirstStartReadWholeArtifact(t, path, cm.MaxHashiCorpInitializationTransitionProofBytes, false), want) {
				t.Fatalf("whole fixture common artifact differs for %s: %s", id, path)
			}
		}
		artifacts.Members[id] = cm.HashiCorpInitializationTransitionMemberArtifacts{
			Sidecar:              metaFirstStartReadWholeArtifact(t, cm.HashiCorpFirstStartRestorePath(directory), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
			ServingHold:          metaFirstStartReadWholeArtifact(t, cm.HashiCorpFirstStartServingHoldPath(directory), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
			ServingHistoryOrigin: metaFirstStartReadWholeArtifact(t, cm.HashiCorpFirstStartServingHistoryOriginPath(directory), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
			Complete:             metaFirstStartReadWholeArtifact(t, cm.HashiCorpFirstStartActivationCompletePath(directory), cm.MaxHashiCorpInitializationTransitionProofBytes, true),
			EngineIdentity:       metaFirstStartReadWholeArtifact(t, filepath.Join(states[id], "engine-identity.json"), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
			BootstrapState:       metaFirstStartReadWholeArtifact(t, filepath.Join(states[id], "bootstrap-state.json"), cm.MaxHashiCorpInitializationTransitionProofBytes, false),
		}
		history, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), directory, id, "meta")
		if err != nil || history.AuthorizationAttempted || history.Granted || history.AuthorizationSHA256 != "" {
			t.Fatalf("whole collection must start before any authorization attempt: %s %+v %v", id, history, err)
		}
		initialHistory[id] = history
	}
	assertUnreleased := func(proofAbsent bool) {
		t.Helper()
		paths := []string{filepath.Join(root, "serving-release-plan.json"), cm.HashiCorpFirstStartServingReleaseCompletePath(filepath.Join(root, "serving-release-plan.json"))}
		if proofAbsent {
			paths = append(paths, proofPath)
		}
		for _, id := range ids {
			paths = append(paths, cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]), cm.HashiCorpFirstStartServingHistoryIntentPath(roots[id]))
			history, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), roots[id], id, "meta")
			if err != nil || !reflect.DeepEqual(history, initialHistory[id]) {
				t.Fatalf("whole collection changed pre-authorization history: %s %+v %v", id, history, err)
			}
		}
		for _, path := range paths {
			if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("whole collection published proof/plan/intent/grant unexpectedly: %s %v", path, err)
			}
		}
	}
	assertUnreleased(true)
	admin := specs[leader].Config.Identities["admin-ak"]
	spec := cm.HashiCorpInitializationTransitionSpec{Version: cm.HashiCorpInitializationTransitionProtocolVersion, AuthorityService: "meta", RolloutMigrationID: request.RolloutMigrationID,
		SourceImage: source, LeaderNodeID: ids[leader], Artifacts: artifacts, AuthorityDirectories: directories, Endpoints: endpoints,
		RPC: cluster.RPCClientConfig{ClusterID: specs[leader].Config.ClusterID, NodeID: "meta", AccessKeyID: "admin-ak", SecretAccessKey: admin.SecretAccessKey, MaxMessageBytes: 64 << 20}, Limits: request.Limits}
	cloneMap := func(in map[string]string) map[string]string {
		out := make(map[string]string, len(in))
		for k, v := range in {
			out[k] = v
		}
		return out
	}
	negatives := []struct {
		name string
		spec cm.HashiCorpInitializationTransitionSpec
	}{}
	missing := spec
	missing.Endpoints = cloneMap(endpoints)
	delete(missing.Endpoints, ids[0])
	negatives = append(negatives, struct {
		name string
		spec cm.HashiCorpInitializationTransitionSpec
	}{"missing-endpoint", missing})
	unknown := spec
	unknown.Endpoints = cloneMap(endpoints)
	unknown.AuthorityDirectories = cloneMap(directories)
	delete(unknown.Endpoints, ids[0])
	delete(unknown.AuthorityDirectories, ids[0])
	unknown.Endpoints["unknown-member"] = endpoints[ids[0]]
	unknown.AuthorityDirectories["unknown-member"] = directories[ids[0]]
	negatives = append(negatives, struct {
		name string
		spec cm.HashiCorpInitializationTransitionSpec
	}{"unknown-member-map", unknown})
	// Swap the two actual follower endpoints. Both are valid owned servers,
	// so this exercises response ExpectedNodeID binding without a toy RPC.
	followers := []string{}
	for index, id := range ids {
		if index != leader {
			followers = append(followers, id)
		}
	}
	swapped := spec
	swapped.Endpoints = cloneMap(endpoints)
	swapped.Endpoints[followers[0]], swapped.Endpoints[followers[1]] = swapped.Endpoints[followers[1]], swapped.Endpoints[followers[0]]
	negatives = append(negatives, struct {
		name string
		spec cm.HashiCorpInitializationTransitionSpec
	}{"swapped-real-follower-endpoints", swapped})
	records := spec
	records.Limits.Records = 1
	negatives = append(negatives, struct {
		name string
		spec cm.HashiCorpInitializationTransitionSpec
	}{"record-limit", records})
	byteLimit := spec
	byteLimit.Limits.Bytes = 1
	negatives = append(negatives, struct {
		name string
		spec cm.HashiCorpInitializationTransitionSpec
	}{"byte-limit", byteLimit})
	wrongSource := spec
	wrongSource.SourceImage = append(append([]byte(nil), source...), 0)
	negatives = append(negatives, struct {
		name string
		spec cm.HashiCorpInitializationTransitionSpec
	}{"wrong-original-source", wrongSource})
	for _, negative := range negatives {
		ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
		got, err := cm.CollectHashiCorpInitializationTransition(ctx, negative.spec)
		cancel()
		if err == nil || !reflect.DeepEqual(got, cm.HashiCorpInitializationTransitionProofSet{}) {
			t.Fatalf("whole collector accepted invalid %s or returned partial proof: %v", negative.name, err)
		}
		runtime.NegativeCases = append(runtime.NegativeCases, negative.name)
		assertUnreleased(true)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var proof cm.HashiCorpInitializationTransitionProofSet
	for {
		runtime.PositiveAttempts++
		got, err := cm.CollectHashiCorpInitializationTransition(ctx, spec)
		if err == nil {
			proof = got
			break
		}
		if !reflect.DeepEqual(got, cm.HashiCorpInitializationTransitionProofSet{}) {
			t.Fatal("whole collector returned partial proof on a failed attempt")
		}
		var rpcError *cluster.RPCError
		code := ""
		if errors.As(err, &rpcError) && rpcError.Code == cluster.CodeUnavailable {
			code = string(cluster.CodeUnavailable)
		} else if errors.Is(err, cm.ErrNotReady) {
			code = "authority-not-ready"
		}
		if code == "" || ctx.Err() != nil {
			t.Fatalf("whole pre-authorization collector failed: %v", err)
		}
		runtime.RetryCodes = append(runtime.RetryCodes, code)
		runtime.RetryDetails = append(runtime.RetryDetails, err.Error())
		assertUnreleased(true)
		select {
		case <-ctx.Done():
			t.Fatalf("whole pre-authorization collector timed out: %v", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	raw, err := cm.MarshalHashiCorpInitializationTransitionProofSet(proof)
	if err != nil {
		t.Fatalf("marshal actual whole proof: %v", err)
	}
	decoded, err := cm.DecodeHashiCorpInitializationTransitionProofSet(raw)
	if err != nil || !reflect.DeepEqual(decoded, proof) {
		t.Fatalf("strict actual whole proof decode: %v", err)
	}
	if err := cm.ValidateHashiCorpInitializationTransitionProofSet(decoded, source); err != nil {
		t.Fatalf("actual whole proof differs from original source: %v", err)
	}
	if decoded.Version != cm.HashiCorpInitializationTransitionProtocolVersion || decoded.AuthorityService != "meta" || decoded.RolloutMigrationID != request.RolloutMigrationID || decoded.TargetDigest != request.TargetDigest || decoded.SourceImageSHA256 != request.SourceImageSHA256 || decoded.LeaderNodeID != ids[leader] || decoded.LeaderTerm == 0 || len(decoded.Members) != len(ids) {
		t.Fatal("actual whole proof lost fixed target/source/leader/member binding")
	}
	initial, err := cm.DecodeProductInitializationTransitionCapture(decoded.InitialLeaderRaw)
	if err != nil {
		t.Fatal(err)
	}
	final, err := cm.DecodeProductInitializationTransitionCapture(decoded.FinalLeaderRaw)
	if err != nil {
		t.Fatal(err)
	}
	if !metaFirstStartWholeSharedCut(initial.Product.Capture.Durable.Native.Application, expected) || !metaFirstStartWholeSharedCut(final.Product.Capture.Durable.Native.Application, expected) || initial.Product.Capture.Owner != final.Product.Capture.Owner {
		t.Fatalf("whole leader sandwich drifted from the original quiet-window cut: expected=%+v initial=%+v final=%+v initial_owner=%+v final_owner=%+v", expected, initial.Product.Capture.Durable.Native.Application, final.Product.Capture.Durable.Native.Application, initial.Product.Capture.Owner, final.Product.Capture.Owner)
	}
	leaderSum := sha256.Sum256(decoded.InitialLeaderRaw)
	anchor := hex.EncodeToString(leaderSum[:])
	var seed cm.HashiCorpAuthoritySeedInventory
	if err := json.Unmarshal(artifacts.SeedInventory, &seed); err != nil {
		t.Fatal(err)
	}
	checkSeed := func(node, id string, files, size uint64, digest string) {
		t.Helper()
		for _, row := range seed.Members {
			if row.NodeID == node {
				if id == "" || files != 2 || files != row.SnapshotFiles || size != row.SnapshotBytes || digest != row.SnapshotsSHA256 {
					t.Fatalf("whole proof lost original full seed inventory subtree: %s", node)
				}
				return
			}
		}
		t.Fatalf("whole proof seed member absent: %s", node)
	}
	checkSeed(ids[leader], initial.SeedTree.ID, initial.SeedTree.Files, initial.SeedTree.Bytes, initial.SeedTree.SHA256)
	checkSeed(ids[leader], final.SeedTree.ID, final.SeedTree.Files, final.SeedTree.Bytes, final.SeedTree.SHA256)
	for index, member := range decoded.Members {
		p, err := cm.DecodeHashiCorpMemberInitializationTransitionCapture(member.Raw)
		if err != nil || member.NodeID != ids[index] || p.Member.ExpectedNodeID != ids[index] || !p.Member.LocalOnly || p.Member.LeaderEvidenceSHA256 != anchor || !metaFirstStartWholeSharedCut(p.Member.Application, expected) {
			t.Fatalf("whole proof member lost exact endpoint/original leader raw binding: %s %v", member.NodeID, err)
		}
		checkSeed(member.NodeID, p.SeedTree.ID, p.SeedTree.Files, p.SeedTree.Bytes, p.SeedTree.SHA256)
	}
	if bytes.Contains(raw, []byte(`"source_image":`)) || bytes.Contains(raw, []byte(`"secret_access_key":`)) || bytes.Contains(metaFirstStartWholeWithoutPublicRollout(t, raw, request.RolloutMigrationID), []byte(admin.SecretAccessKey)) {
		t.Fatal("whole proof disclosed raw source or RPC credentials")
	}
	assertUnreleased(true)
	metaFirstStartWriteWholeArtifact(t, proofPath, raw)
	assertUnreleased(false)
	proofSum := sha256.Sum256(raw)
	runtime.ProofSHA256 = hex.EncodeToString(proofSum[:])
	runtime.Status = "collected-and-validated-no-release"
	t.Logf("actual meta whole authenticated proof members=3 attempts=%d bytes=%d sha=%s; original opaque release fixture remains unchanged", runtime.PositiveAttempts, len(raw), runtime.ProofSHA256)
}

func metaFirstStartWholeSharedCut(a, b cm.HashiCorpApplicationCut) bool {
	return a.Version == b.Version && a.ClusterID == b.ClusterID && a.Incarnation == b.Incarnation && a.Epoch == b.Epoch && a.Last == b.Last && a.Committed == b.Committed && a.Applied == b.Applied && a.HeadHash == b.HeadHash && reflect.DeepEqual(a.DomainApplied, b.DomainApplied)
}

// Retain exact canonical published bytes; the production collector/codec
// validates their concrete schemas. Never regenerate original inventory rows.
func metaFirstStartReadWholeArtifact(t *testing.T, path string, limit int, optional bool) []byte {
	t.Helper()
	before, err := os.Lstat(path)
	if optional && errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read whole artifact %s: %v", path, err)
	}
	if !before.Mode().IsRegular() || before.Size() <= 0 || before.Size() > int64(limit) {
		t.Fatalf("invalid whole artifact type/size: %s", path)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil || !os.SameFile(before, info) {
		file.Close()
		t.Fatalf("whole artifact changed before read: %s %v", path, err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	after, statErr := file.Stat()
	closeErr := file.Close()
	if readErr != nil || statErr != nil || closeErr != nil || len(raw) > limit || int64(len(raw)) != before.Size() || after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) {
		t.Fatalf("whole artifact changed/failed bounded read: %s read=%v stat=%v close=%v", path, readErr, statErr, closeErr)
	}
	return raw
}

func metaFirstStartWriteWholeArtifact(t *testing.T, path string, raw []byte) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Errorf("no-replace whole test evidence %s: %v", path, err)
		return
	}
	n, writeErr := file.Write(raw)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil || n != len(raw) {
		t.Errorf("write whole test evidence %s: n=%d err=%v close=%v", path, n, writeErr, closeErr)
	}
}

// This fixture deliberately reuses its public rollout ID bytes as its admin
// secret. Preserve the secret scan while excluding only typed public rollout
// ID fields, whose exact expected value is independently checked throughout.
func metaFirstStartWholeWithoutPublicRollout(t *testing.T, raw []byte, rollout string) []byte {
	t.Helper()
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatal(err)
	}
	var walk func(any)
	walk = func(value any) {
		switch v := value.(type) {
		case map[string]any:
			for key, child := range v {
				if key == "rollout_migration_id" {
					if child != rollout {
						t.Fatal("foreign public rollout ID during credential scan")
					}
					v[key] = "public-rollout-identity"
				} else {
					walk(child)
				}
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(value)
	out, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

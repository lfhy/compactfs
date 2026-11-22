//go:build ignore

// The weighted-cluster regression launches this helper as an independent
// writer. It prepares a real immutable upload, renews the bearer write ticket
// through the authenticated Meta RPC, then uses only the renewed three-replica
// grants to upload and publish before committing the inode mapping.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

const directGrantFormat = 2

type wireRef struct {
	chunk.Ref
	Manifest []byte `json:"manifest,omitempty"`
}

func toWire(ref chunk.Ref) wireRef { return wireRef{ref, []byte(ref.Manifest)} }
func (w wireRef) ref() chunk.Ref {
	ref := w.Ref
	ref.Manifest = string(w.Manifest)
	return ref
}

type contentProbe struct {
	Hash    string `json:"hash"`
	RawSize int64  `json:"raw_size"`
}

type dataGrant struct {
	Node        clusterdata.Node     `json:"node"`
	Transfer    clusterdata.Transfer `json:"transfer"`
	Credentials cluster.Credentials  `json:"credentials"`
}

type directPlan struct {
	GrantFormat int                    `json:"grant_format,omitempty"`
	ID          string                 `json:"id,omitempty"`
	LeaseEpoch  uint64                 `json:"lease_epoch,omitempty"`
	LeaseFence  uint64                 `json:"lease_fence,omitempty"`
	Version     string                 `json:"version"`
	Size        int64                  `json:"size"`
	Index       int                    `json:"index"`
	Ref         wireRef                `json:"ref"`
	Leaves      map[string][]dataGrant `json:"leaves,omitempty"`
	Expires     time.Time              `json:"expires"`
	RenewAfter  time.Time              `json:"renew_after,omitempty"`
}

type directObject struct {
	ID       string      `json:"id"`
	Ref      wireRef     `json:"ref"`
	Existing bool        `json:"existing"`
	Grants   []dataGrant `json:"grants,omitempty"`
}

type entryReply struct {
	Inode uint64 `json:"inode"`
}

type volumeReply struct {
	NamespaceID        string `json:"namespace_id,omitempty"`
	Direct             bool   `json:"direct,omitempty"`
	WriterRenew        bool   `json:"writer_renew,omitempty"`
	WriterRenewObjects bool   `json:"writer_renew_objects,omitempty"`
	Version            int    `json:"version"`
	VolumeID           string `json:"volume_id"`
	MaxIO              int    `json:"max_io"`
}

type request struct {
	Contents    []contentProbe          `json:"contents,omitempty"`
	GrantFormat int                     `json:"grant_format,omitempty"`
	Lease       string                  `json:"lease,omitempty"`
	LeaseEpoch  uint64                  `json:"lease_epoch,omitempty"`
	LeaseFence  uint64                  `json:"lease_fence,omitempty"`
	ObjectID    string                  `json:"object_id,omitempty"`
	Descriptor  *clusterdata.Descriptor `json:"descriptor,omitempty"`
	Reference   wireRef                 `json:"reference,omitempty"`
	Receipts    []clusterdata.Receipt   `json:"receipts,omitempty"`
	Session     string                  `json:"session"`
	Handle      string                  `json:"handle,omitempty"`
	Inode       uint64                  `json:"inode,omitempty"`
	Parent      uint64                  `json:"parent,omitempty"`
	Name        string                  `json:"name,omitempty"`
	Offset      int64                   `json:"offset,omitempty"`
	Size        int64                   `json:"size,omitempty"`
}

type reply struct {
	Objects []directObject `json:"objects,omitempty"`
	Direct  *directPlan    `json:"direct,omitempty"`
	Object  *directObject  `json:"object,omitempty"`
	Errno   uint32         `json:"errno,omitempty"`
	Message string         `json:"message,omitempty"`
	Volume  *volumeReply   `json:"volume,omitempty"`
	Entry   entryReply     `json:"entry,omitempty"`
	Handle  string         `json:"handle,omitempty"`
}

func (r reply) err(method string) error {
	if r.Errno == 0 {
		return nil
	}
	return fmt.Errorf("%s: %s: %w", method, r.Message, syscall.Errno(r.Errno))
}

type control struct {
	rpc     *cluster.RPCClient
	session string
}

func (c *control) call(ctx context.Context, method string, q request) (reply, error) {
	q.Session = c.session
	var r reply
	if err := c.rpc.Call(ctx, method, q, &r); err != nil {
		return r, fmt.Errorf("%s: %w", method, err)
	}
	return r, r.err(method)
}

type planStage struct {
	Stage             string         `json:"stage"`
	Inode             uint64         `json:"inode"`
	LeaseID           string         `json:"lease_id"`
	Epoch             uint64         `json:"lease_epoch"`
	PreviousEpoch     uint64         `json:"previous_lease_epoch,omitempty"`
	Fence             uint64         `json:"lease_fence"`
	Offset            int64          `json:"offset"`
	Bytes             int            `json:"bytes"`
	PayloadHash       string         `json:"payload_hash"`
	PlanExpires       time.Time      `json:"plan_expires"`
	RenewAfter        time.Time      `json:"renew_after,omitempty"`
	GrantFormat       int            `json:"grant_format"`
	Version           string         `json:"version"`
	Size              int64          `json:"size"`
	Index             int            `json:"index"`
	ObjectID          string         `json:"object_id"`
	ObjectRef         wireRef        `json:"object_ref"`
	GrantNodes        []string       `json:"grant_nodes"`
	GrantIncarnations []string       `json:"grant_incarnations"`
	UploadIDs         []string       `json:"upload_ids"`
	AttemptIDs        []string       `json:"attempt_ids"`
	GrantExpires      []time.Time    `json:"grant_expires"`
	TokenSHA256       []string       `json:"token_sha256"`
	Receipts          []receiptStage `json:"receipts,omitempty"`
	PublishedHash     string         `json:"published_hash,omitempty"`
	PublishedVolumeID string         `json:"published_volume_id,omitempty"`
	ReadbackHash      string         `json:"readback_hash,omitempty"`
	ReadbackVerified  bool           `json:"readback_verified,omitempty"`
	Ordinal           map[string]int `json:"ordinal,omitempty"`
	Extra             map[string]any `json:"extra,omitempty"`
}

type receiptStage struct {
	NodeID             string    `json:"node_id"`
	StorageIncarnation string    `json:"storage_incarnation"`
	DurableAt          time.Time `json:"durable_at"`
}

type result struct {
	Success           bool      `json:"success"`
	Path              string    `json:"path"`
	Inode             uint64    `json:"inode"`
	PayloadHash       string    `json:"payload_hash"`
	PreparedEpoch     uint64    `json:"prepared_epoch"`
	RenewedEpoch      uint64    `json:"renewed_epoch"`
	Fence             uint64    `json:"fence"`
	ObjectID          string    `json:"object_id"`
	PublishedHash     string    `json:"published_hash"`
	PublishedVolumeID string    `json:"published_volume_id"`
	Receipts          int       `json:"receipts"`
	CommitOutcome     string    `json:"commit_outcome"`
	CommitError       string    `json:"commit_error,omitempty"`
	ReadbackHash      string    `json:"readback_hash,omitempty"`
	ReadbackVerified  bool      `json:"readback_verified"`
	GrantTokensStable bool      `json:"grant_tokens_unchanged"`
	GrantScopeStable  bool      `json:"grant_scope_unchanged"`
	Completed         time.Time `json:"completed_utc"`
}

func digest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func grantKey(g dataGrant) string {
	return g.Node.NodeID + "\x00" + g.Transfer.StorageIncarnation
}

func validateGrantSet(grants []dataGrant) ([]string, []string, []string, []string, []time.Time, []string, error) {
	if len(grants) != 3 {
		return nil, nil, nil, nil, nil, nil, fmt.Errorf("got %d grants, want 3", len(grants))
	}
	nodes := make([]string, len(grants))
	incarnations := make([]string, len(grants))
	uploads := make([]string, len(grants))
	attempts := make([]string, len(grants))
	expires := make([]time.Time, len(grants))
	tokens := make([]string, len(grants))
	seen := make(map[string]bool, len(grants))
	for i, grant := range grants {
		key := grantKey(grant)
		if grant.Node.NodeID == "" || grant.Transfer.NodeID != grant.Node.NodeID ||
			grant.Transfer.StorageIncarnation == "" || grant.Transfer.UploadID == "" ||
			grant.Transfer.AttemptID == "" || grant.Credentials.SecurityToken == "" ||
			grant.Credentials.AccessKeyID == "" || grant.Credentials.SecretAccessKey == "" ||
			seen[key] {
			return nil, nil, nil, nil, nil, nil, errors.New("invalid or duplicate three-replica upload grant")
		}
		seen[key] = true
		nodes[i] = grant.Node.NodeID
		incarnations[i] = grant.Transfer.StorageIncarnation
		uploads[i] = grant.Transfer.UploadID
		attempts[i] = grant.Transfer.AttemptID
		expires[i] = grant.Credentials.Expiration
		tokens[i] = digest(grant.Credentials.SecurityToken)
	}
	return nodes, incarnations, uploads, attempts, expires, tokens, nil
}

func validateRenewed(previous directPlan, oldObject directObject, next directPlan, nextObject directObject) error {
	if next.ID != previous.ID || next.GrantFormat != directGrantFormat || next.Version != previous.Version ||
		next.Size != previous.Size || next.LeaseFence != previous.LeaseFence ||
		next.LeaseEpoch <= previous.LeaseEpoch || !next.RenewAfter.After(time.Now()) || !next.Expires.After(time.Now()) {
		return fmt.Errorf("renewed lease scope changed: previous=%+v next=%+v", previous, next)
	}
	if nextObject.ID != oldObject.ID || nextObject.Ref.ref() != oldObject.Ref.ref() || nextObject.Existing {
		return fmt.Errorf("renewed object identity changed: previous=%+v next=%+v", oldObject, nextObject)
	}
	oldGrants := make(map[string]dataGrant, len(oldObject.Grants))
	for _, grant := range oldObject.Grants {
		oldGrants[grantKey(grant)] = grant
	}
	if len(oldGrants) != 3 || len(nextObject.Grants) != 3 {
		return errors.New("renewed object does not retain three distinct grants")
	}
	now := time.Now()
	seen := make(map[string]bool, len(nextObject.Grants))
	for _, grant := range nextObject.Grants {
		key := grantKey(grant)
		old, found := oldGrants[key]
		if !found || seen[key] || grant.Transfer != old.Transfer || grant.Node.NodeID != old.Node.NodeID ||
			!reflect.DeepEqual(grant.Node.Endpoints, old.Node.Endpoints) ||
			!grant.Credentials.Expiration.After(now) || grant.Credentials.Expiration.After(next.Expires) {
			return fmt.Errorf("renewed grant scope or deadline changed for %q", key)
		}
		seen[key] = true
	}
	return nil
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	closeErr := file.Close()
	return errors.Join(writeErr, closeErr)
}

func waitFile(ctx context.Context, path string) error {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func addControlArgs(base string) (string, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return "", errors.New("invalid server URL")
	}
	if u.Scheme == "http" {
		u.Scheme = "ws"
	} else if u.Scheme == "https" {
		u.Scheme = "wss"
	} else if u.Scheme != "ws" && u.Scheme != "wss" {
		return "", errors.New("server must use http(s) or ws(s)")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/v1/control"
	u.RawQuery, u.Fragment = "", ""
	return u.String(), nil
}

func proxyNode(grant dataGrant, server string) clusterdata.Node {
	node := grant.Node
	node.Endpoints = []string{strings.TrimRight(server, "/") + "/nodes/" + node.NodeID}
	return node
}

func putObject(ctx context.Context, httpClient *http.Client, route, server string, grant dataGrant, encoded []byte) (clusterdata.Receipt, error) {
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{
		HTTPClient:     httpClient,
		MaxObjectBytes: int64(len(encoded)),
		MaxConcurrent:  3,
		Authorize: func(request *http.Request, operation clusterdata.Operation, transfer clusterdata.Transfer) error {
			id, err := cluster.NewSecret()
			if err != nil {
				return err
			}
			return cluster.SignRequest(request, grant.Credentials, cluster.RequestScope{
				TargetNodeID: transfer.NodeID,
				Operation:    string(operation),
				Object:       clusterdata.TransferObject(transfer),
				RequestID:    id,
			})
		},
		VerifyResponse: func(response *http.Response, operation clusterdata.Operation, transfer clusterdata.Transfer) error {
			return clusterdata.VerifyResponse(grant.Credentials.SecretAccessKey, response, operation, transfer)
		},
		VerifyReceipt: func(clusterdata.Receipt) error { return nil },
	})
	if err != nil {
		return clusterdata.Receipt{}, err
	}
	defer client.Close()
	node := grant.Node
	if route == "proxy" {
		node = proxyNode(grant, server)
	}
	return client.Put(ctx, node, grant.Transfer, bytes.NewReader(encoded))
}

func uploadReceipts(ctx context.Context, httpClient *http.Client, route, server string, object directObject, encoded []byte) ([]clusterdata.Receipt, []receiptStage, error) {
	receipts := make([]clusterdata.Receipt, len(object.Grants))
	stages := make([]receiptStage, len(object.Grants))
	errorsCh := make(chan error, len(object.Grants))
	var wg sync.WaitGroup
	for i, grant := range object.Grants {
		wg.Add(1)
		go func(i int, grant dataGrant) {
			defer wg.Done()
			receipt, err := putObject(ctx, httpClient, route, server, grant, encoded)
			if err != nil {
				errorsCh <- fmt.Errorf("data PUT %s: %w", grant.Node.NodeID, err)
				return
			}
			receipts[i] = receipt
			stages[i] = receiptStage{NodeID: receipt.NodeID, StorageIncarnation: receipt.StorageIncarnation, DurableAt: receipt.DurableAt}
		}(i, grant)
	}
	wg.Wait()
	close(errorsCh)
	var errs []error
	for err := range errorsCh {
		errs = append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, nil, err
	}
	for i, receipt := range receipts {
		if receipt.NodeID != object.Grants[i].Node.NodeID || receipt.StorageIncarnation != object.Grants[i].Transfer.StorageIncarnation ||
			receipt.DurableAt.IsZero() || receipt.Transfer != object.Grants[i].Transfer {
			return nil, nil, fmt.Errorf("invalid durable receipt from %s", object.Grants[i].Node.NodeID)
		}
	}
	return receipts, stages, nil
}

func readBack(ctx context.Context, server, route string, cfg cluster.Config, httpClient *http.Client, name string, want []byte) (string, error) {
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{
		Server: server, DataRoute: route,
		ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID,
		AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey,
		NamespaceID: cfg.NamespaceID, HTTPClient: httpClient,
	})
	if err != nil {
		return "", err
	}
	defer client.Close()
	entry, err := client.Lookup(ctx, 1, name)
	if err != nil {
		return "", err
	}
	file, err := client.OpenData(ctx, entry.Inode)
	if err != nil {
		return "", err
	}
	got := make([]byte, len(want))
	n, readErr := file.ReadAt(ctx, got, 0)
	if errors.Is(readErr, io.EOF) {
		readErr = nil
	}
	closeErr := file.Close(ctx)
	if err := errors.Join(readErr, closeErr); err != nil {
		return "", err
	}
	if n != len(want) || !bytes.Equal(got, want) {
		return "", fmt.Errorf("read-back differs: bytes=%d", n)
	}
	return chunk.Hash(got), nil
}

func run() (runErr error) {
	server := flag.String("server", "", "Gateway URL")
	credentials := flag.String("credentials", "", "client credentials file")
	directory := flag.String("barrier", "", "test coordination directory")
	name := flag.String("path", "", "existing one-chunk file under the namespace root")
	payloadPath := flag.String("payload", "", "unique replacement bytes")
	route := flag.String("route", "proxy", "direct or proxy")
	expectCommit := flag.String("expect-commit", "success", "success or stale")
	resultPath := flag.String("result", "", "JSON result path")
	flag.Parse()
	if *server == "" || *credentials == "" || *directory == "" || *name == "" || *payloadPath == "" || *resultPath == "" {
		return errors.New("server, credentials, barrier, path, payload and result are required")
	}
	if *route != "direct" && *route != "proxy" {
		return errors.New("route must be direct or proxy")
	}
	if *expectCommit != "success" && *expectCommit != "stale" {
		return errors.New("expect-commit must be success or stale")
	}
	payload, err := os.ReadFile(*payloadPath)
	if err != nil {
		return err
	}
	if len(payload) == 0 {
		return errors.New("payload must not be empty")
	}
	hash := chunk.Hash(payload)
	cfg, err := cluster.LoadConfig(*credentials)
	if err != nil {
		return err
	}
	if cfg.Role != "client" && cfg.Role != "reader" {
		return errors.New("helper requires a client identity")
	}
	controlURL, err := addControlArgs(*server)
	if err != nil {
		return err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: 2 * time.Minute}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	rpc, err := cluster.DialRPC(ctx, controlURL, cluster.RPCClientConfig{
		ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID,
		AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey,
		HTTPClient: httpClient, MaxMessageBytes: 4 << 20,
	})
	if err != nil {
		return err
	}
	defer rpc.Close()
	session, err := cluster.NewSecret()
	if err != nil {
		return err
	}
	ctl := &control{rpc: rpc, session: session}
	ignoreExpectedLeaseLossClose := false
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, closeErr := ctl.call(cleanup, "session.close", request{})
		if !ignoreExpectedLeaseLossClose {
			runErr = errors.Join(runErr, closeErr)
		}
	}()

	volume, err := ctl.call(ctx, "volume", request{})
	if err != nil {
		return err
	}
	if volume.Volume == nil || !volume.Volume.Direct || !volume.Volume.WriterRenewObjects ||
		volume.Volume.NamespaceID != cfg.NamespaceID || volume.Volume.MaxIO < len(payload) {
		return fmt.Errorf("volume lacks direct object renewal support: %+v", volume.Volume)
	}
	lookup, err := ctl.call(ctx, "lookup", request{Parent: 1, Name: *name})
	if err != nil {
		return err
	}
	if lookup.Entry.Inode == 0 {
		return errors.New("lookup returned no inode")
	}
	opened, err := ctl.call(ctx, "open", request{Inode: lookup.Entry.Inode})
	if err != nil {
		return err
	}
	if opened.Handle == "" {
		return errors.New("open returned no handle")
	}
	handle := opened.Handle
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, closeErr := ctl.call(cleanup, "file.close", request{Handle: handle})
		if !ignoreExpectedLeaseLossClose {
			runErr = errors.Join(runErr, closeErr)
		}
	}()

	begin, err := ctl.call(ctx, "direct.begin", request{Handle: handle, Offset: 0, Size: int64(len(payload)), GrantFormat: directGrantFormat})
	if err != nil {
		return err
	}
	if begin.Direct == nil || begin.Direct.ID == "" || begin.Direct.LeaseEpoch == 0 || begin.Direct.LeaseFence == 0 ||
		begin.Direct.Version == "" || begin.Direct.Size < int64(len(payload)) {
		return fmt.Errorf("invalid initial direct plan: %+v", begin.Direct)
	}
	plan := *begin.Direct
	probe, err := ctl.call(ctx, "direct.lookup", request{
		Handle: handle, Lease: plan.ID,
		Contents: []contentProbe{{Hash: hash, RawSize: int64(len(payload))}},
	})
	if err != nil {
		return err
	}
	if len(probe.Objects) != 1 || probe.Objects[0].Existing {
		return errors.New("payload was already deduplicated; the test requires a unique immutable object")
	}
	descriptor, err := clusterdata.NewScopedDescriptor(volume.Volume.NamespaceID, hash, int64(len(payload)), "raw", payload)
	if err != nil {
		return err
	}
	leaf := chunk.Ref{Hash: hash, RawSize: int64(len(payload)), StoredSize: int64(len(payload)), Codec: "raw"}
	prepared, err := ctl.call(ctx, "direct.prepare", request{
		Handle: handle, Lease: plan.ID, Descriptor: &descriptor, Reference: toWire(leaf),
	})
	if err != nil {
		return err
	}
	if prepared.Object == nil || prepared.Object.ID == "" || prepared.Object.Existing {
		return fmt.Errorf("invalid prepared object: %+v", prepared.Object)
	}
	object := *prepared.Object
	oldNodes, oldIncs, oldUploads, oldAttempts, oldExpires, oldTokens, err := validateGrantSet(object.Grants)
	if err != nil {
		return err
	}
	preparedStage := planStage{
		Stage: "prepared", Inode: lookup.Entry.Inode, LeaseID: plan.ID, Epoch: plan.LeaseEpoch,
		Fence: plan.LeaseFence, Offset: 0, Bytes: len(payload), PayloadHash: hash,
		PlanExpires: plan.Expires, RenewAfter: plan.RenewAfter, GrantFormat: plan.GrantFormat,
		Version: plan.Version, Size: plan.Size, Index: plan.Index, ObjectID: object.ID,
		ObjectRef: object.Ref, GrantNodes: oldNodes, GrantIncarnations: oldIncs,
		UploadIDs: oldUploads, AttemptIDs: oldAttempts, GrantExpires: oldExpires, TokenSHA256: oldTokens,
	}
	if err := writeJSON(filepath.Join(*directory, "prepared.json"), preparedStage); err != nil {
		return fmt.Errorf("write prepared marker: %w", err)
	}
	if err := waitFile(ctx, filepath.Join(*directory, "continue-prepared")); err != nil {
		return fmt.Errorf("wait before object renewal: %w", err)
	}

	renewed, err := ctl.call(ctx, "direct.renew_object", request{
		Handle: handle, Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch,
		LeaseFence: plan.LeaseFence, ObjectID: object.ID,
	})
	if err != nil {
		return err
	}
	if renewed.Direct == nil || renewed.Object == nil {
		return errors.New("object renewal returned a partial plan")
	}
	if err := validateRenewed(plan, object, *renewed.Direct, *renewed.Object); err != nil {
		return err
	}
	previousEpoch := plan.LeaseEpoch
	plan = *renewed.Direct
	object = *renewed.Object
	newNodes, newIncs, newUploads, newAttempts, newExpires, newTokens, err := validateGrantSet(object.Grants)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(oldNodes, newNodes) || !reflect.DeepEqual(oldIncs, newIncs) ||
		!reflect.DeepEqual(oldUploads, newUploads) || !reflect.DeepEqual(oldAttempts, newAttempts) {
		return errors.New("renewal changed replica, upload or attempt identity")
	}
	tokensStable := reflect.DeepEqual(oldTokens, newTokens)
	if tokensStable {
		return errors.New("object renewal did not issue fresh bearer tickets")
	}
	renewedStage := planStage{
		Stage: "renewed", Inode: lookup.Entry.Inode, LeaseID: plan.ID, Epoch: plan.LeaseEpoch,
		PreviousEpoch: previousEpoch, Fence: plan.LeaseFence, Offset: 0, Bytes: len(payload),
		PayloadHash: hash, PlanExpires: plan.Expires, RenewAfter: plan.RenewAfter,
		GrantFormat: plan.GrantFormat, Version: plan.Version, Size: plan.Size, Index: plan.Index,
		ObjectID: object.ID, ObjectRef: object.Ref, GrantNodes: newNodes, GrantIncarnations: newIncs,
		UploadIDs: newUploads, AttemptIDs: newAttempts, GrantExpires: newExpires, TokenSHA256: newTokens,
	}
	if err := writeJSON(filepath.Join(*directory, "renewed.json"), renewedStage); err != nil {
		return fmt.Errorf("write renewed marker: %w", err)
	}
	if err := waitFile(ctx, filepath.Join(*directory, "continue-put")); err != nil {
		return fmt.Errorf("wait before renewed upload: %w", err)
	}

	receipts, receiptStages, err := uploadReceipts(ctx, httpClient, *route, *server, object, payload)
	if err != nil {
		return err
	}
	published, err := ctl.call(ctx, "direct.publish", request{
		Handle: handle, Lease: plan.ID, ObjectID: object.ID, Receipts: receipts,
	})
	if err != nil {
		return err
	}
	if published.Object == nil || !published.Object.Existing || published.Object.Ref.ref() != object.Ref.ref() {
		return fmt.Errorf("publish returned a noncanonical object: %+v", published.Object)
	}
	publishedStage := planStage{
		Stage: "published", Inode: lookup.Entry.Inode, LeaseID: plan.ID, Epoch: plan.LeaseEpoch,
		PreviousEpoch: previousEpoch, Fence: plan.LeaseFence, Offset: 0, Bytes: len(payload),
		PayloadHash: hash, PlanExpires: plan.Expires, GrantFormat: plan.GrantFormat,
		Version: plan.Version, Size: plan.Size, Index: plan.Index, ObjectID: object.ID,
		ObjectRef: published.Object.Ref, GrantNodes: newNodes, GrantIncarnations: newIncs,
		UploadIDs: newUploads, AttemptIDs: newAttempts, GrantExpires: newExpires,
		TokenSHA256: newTokens, Receipts: receiptStages,
		PublishedHash: published.Object.Ref.ref().Hash, PublishedVolumeID: published.Object.Ref.ref().DataVolumeID,
	}
	if err := writeJSON(filepath.Join(*directory, "published.json"), publishedStage); err != nil {
		return fmt.Errorf("write published marker: %w", err)
	}
	if err := waitFile(ctx, filepath.Join(*directory, "continue-commit")); err != nil {
		return fmt.Errorf("wait before commit: %w", err)
	}
	commitErr := func() error {
		_, err := ctl.call(ctx, "direct.commit", request{Handle: handle, Lease: plan.ID, Reference: published.Object.Ref})
		return err
	}()
	commitOutcome := "success"
	if commitErr != nil {
		commitOutcome = "error"
		if errors.Is(commitErr, syscall.ESTALE) {
			commitOutcome = "stale"
		}
	}
	item := result{
		Path: *name, Inode: lookup.Entry.Inode, PayloadHash: hash,
		PreparedEpoch: previousEpoch, RenewedEpoch: plan.LeaseEpoch, Fence: plan.LeaseFence,
		ObjectID: object.ID, PublishedHash: published.Object.Ref.ref().Hash,
		PublishedVolumeID: published.Object.Ref.ref().DataVolumeID, Receipts: len(receipts),
		CommitOutcome:     commitOutcome,
		GrantTokensStable: tokensStable,
		GrantScopeStable: reflect.DeepEqual(oldNodes, newNodes) && reflect.DeepEqual(oldIncs, newIncs) &&
			reflect.DeepEqual(oldUploads, newUploads) && reflect.DeepEqual(oldAttempts, newAttempts),
		Completed: time.Now().UTC(),
	}
	if commitErr != nil {
		item.CommitError = commitErr.Error()
	}
	if commitOutcome == "stale" {
		if *expectCommit == "stale" {
			ignoreExpectedLeaseLossClose = true
			item.Success = true
			return writeJSON(*resultPath, item)
		}
		if err := writeJSON(*resultPath, item); err != nil {
			return err
		}
		return errors.Join(errors.New("direct.commit unexpectedly returned stale"), commitErr)
	}
	if commitErr != nil {
		if err := writeJSON(*resultPath, item); err != nil {
			return errors.Join(commitErr, err)
		}
		return commitErr
	}

	readHash, err := readBack(ctx, *server, *route, cfg, httpClient, *name, payload)
	if err != nil {
		item.CommitError = err.Error()
		if writeErr := writeJSON(*resultPath, item); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		return err
	}
	item.ReadbackHash = readHash
	item.ReadbackVerified = readHash == hash
	if !item.ReadbackVerified {
		item.CommitError = "read-back hash differs from the published payload"
		if err := writeJSON(*resultPath, item); err != nil {
			return errors.Join(errors.New(item.CommitError), err)
		}
		return errors.New(item.CommitError)
	}
	if *expectCommit == "success" {
		item.Success = true
	}
	if err := writeJSON(*resultPath, item); err != nil {
		return err
	}
	if *expectCommit != "success" {
		return errors.New("direct.commit unexpectedly succeeded")
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

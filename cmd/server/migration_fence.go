package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"

	lfhflag "github.com/lfhy/flag"
)

const (
	migrationFenceRequestMaxBytes  = 64 << 10
	migrationFenceEvidenceMaxBytes = 1 << 20
)

// migrationFenceCommand exposes the authenticated Authority migration fence
// lifecycle. It only sends an already prepared canonical fence to the serving
// control plane; it does not stop services, copy native files, or claim a
// cross-host rollout.
type migrationFenceCommand struct {
	gatewayOptions conf.GatewayOptions
	action         string
	config, server string
	service        string
	fenceFile      string
	evidenceFile   string
	migrationID    string
	timeout        time.Duration
}

func (c *migrationFenceCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server migration-fence requires fence, clear or status")
	}
	c.action, args = args[0], args[1:]
	if c.action != "fence" && c.action != "clear" && c.action != "status" {
		return errors.New("server migration-fence action must be fence, clear or status")
	}
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-fence "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "migration_fence", "credentials", "", "admin.json identity")
	f.StringConfigVar(&c.server, "server", "migration_fence", "server", "", "Meta/Gateway URL; defaults to the identity meta_server")
	f.StringConfigVar(&c.service, "service", "migration_fence", "service", "meta", "control service: meta or auth")
	f.DurationConfigVar(&c.timeout, "timeout", "migration_fence", "timeout", 2*time.Minute, "whole RPC deadline")
	originalGateway := c.gatewayOptions
	gatewayDefault := clusterruntime.GatewayDefault(originalGateway)
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", gatewayDefault, "gateway base URL")
	switch c.action {
	case "fence":
		f.StringConfigVar(&c.fenceFile, "fence-file", "migration_fence", "fence_file", "", "JSON file containing {\"fence\":{...}}")
		f.StringConfigVar(&c.evidenceFile, "evidence-file", "migration_fence", "evidence_file", "", "durably publish the authenticated quiesce response")
	case "clear":
		f.StringConfigVar(&c.migrationID, "migration-id", "migration_fence", "migration_id", "", "exact migration ID")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if originalGateway.FromCLI {
		c.gatewayOptions.Gateway = originalGateway.Gateway
	}
	if c.server == "" && (originalGateway.Explicit || f.GetConfig().IsSet("cluster.gw") || c.gatewayOptions.Gateway != gatewayDefault) {
		c.server, err = clusterruntime.GatewayURL(c.gatewayOptions.Gateway)
		if err != nil {
			return err
		}
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-fence does not accept positional arguments")
	}
	if c.config == "" || c.timeout <= 0 {
		return errors.New("server migration-fence requires an admin cluster config and positive timeout")
	}
	if c.service != "meta" && c.service != "auth" {
		return errors.New("migration-fence service must be meta or auth")
	}
	if c.server != "" {
		if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
			return err
		}
	}
	switch c.action {
	case "fence":
		if c.fenceFile == "" {
			return errors.New("migration-fence fence requires --fence-file")
		}
	case "clear":
		if c.migrationID == "" {
			return errors.New("migration-fence clear requires --migration-id")
		}
	}
	return nil
}

func (c *migrationFenceCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *migrationFenceCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("migration fence control requires admin credentials")
	}
	endpoint := c.server
	rpcConfig := cfg.RPCConfig()
	if c.service == "auth" {
		if endpoint == "" {
			endpoint = c.gatewayOptions.Gateway
		}
		if endpoint == "" {
			return errors.New("auth migration-fence requires --server or --gw")
		}
		endpoint, err = clusterruntime.AuthControlEndpoint(endpoint)
		rpcConfig.NodeID = clusterauth.NodeID
	} else {
		if endpoint == "" {
			endpoint = cfg.MetaServer
		}
		endpoint, err = clusterruntime.ControlEndpoint(endpoint)
	}
	if err != nil {
		return err
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, rpcConfig)
	if err != nil {
		return err
	}
	defer rpc.Close()
	var request any
	var method string
	switch c.action {
	case "fence":
		request, err = readMigrationFenceRequest(c.fenceFile)
		method = authority.MethodMigrationFence
	case "clear":
		request = authority.MigrationClearRequest{MigrationID: c.migrationID}
		method = authority.MethodMigrationClear
	case "status":
		request = struct{}{}
		method = authority.MethodMigrationStatus
	}
	if err != nil {
		return err
	}
	var result authority.MigrationAdminResult
	if err := rpc.Call(ctx, method, request, &result); err != nil {
		return err
	}
	if c.action == "fence" && result.Fence == nil {
		return errors.New("authority returned a fence response without the durable fence")
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if c.evidenceFile != "" {
		if c.action != "fence" {
			return errors.New("migration-fence evidence file requires fence action")
		}
		if err := writeMigrationFenceEvidence(c.evidenceFile, encoded); err != nil {
			return err
		}
	}
	n, err := output.Write(encoded)
	if err != nil {
		return err
	}
	if n != len(encoded) {
		return io.ErrShortWrite
	}
	return nil
}

func writeMigrationFenceEvidence(path string, encoded []byte) error {
	path = conf.ExpandUser(path)
	if path == "" {
		return errors.New("migration fence evidence path is empty")
	}
	if len(encoded) == 0 || len(encoded) > migrationFenceEvidenceMaxBytes {
		return errors.New("migration fence evidence exceeds the bounded output size")
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return errors.New("migration fence evidence path must be a regular non-symlink file")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-migration-fence-evidence-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	n, writeErr := tmp.Write(encoded)
	if writeErr == nil && n != len(encoded) {
		writeErr = io.ErrShortWrite
	}
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}

func readMigrationFenceRequest(path string) (authority.MigrationFenceRequest, error) {
	var request authority.MigrationFenceRequest
	path = conf.ExpandUser(path)
	raw, err := readServerBoundedRegularFile(path, migrationFenceRequestMaxBytes, "migration fence file must be a bounded regular non-symlink file")
	if err != nil {
		return request, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return request, errors.New("migration fence file must contain one JSON object")
	}
	if err := rejectDuplicateMigrationJSONKeys(trimmed); err != nil {
		return request, err
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return request, fmt.Errorf("decode migration fence file: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return request, errors.New("migration fence file contains trailing JSON")
		}
		return request, fmt.Errorf("decode migration fence file trailing data: %w", err)
	}
	return request, nil
}

// rejectDuplicateMigrationJSONKeys keeps the operator file from silently
// changing meaning when a JSON object repeats a key. The authenticated RPC
// handler applies the same fail-closed rule after transport; the CLI must not
// discard the first value before that check can run.
func rejectDuplicateMigrationJSONKeys(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := walkMigrationJSONValue(decoder); err != nil {
		return fmt.Errorf("migration fence file contains invalid JSON: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("migration fence file contains trailing JSON")
		}
		return fmt.Errorf("migration fence file trailing data: %w", err)
	}
	return nil
}

func walkMigrationJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("object key is not a string")
			}
			if _, exists := seen[key]; exists {
				return fmt.Errorf("migration fence file contains duplicate JSON field %q", key)
			}
			seen[key] = struct{}{}
			if err := walkMigrationJSONValue(decoder); err != nil {
				return err
			}
		}
		closeToken, err := decoder.Token()
		if err != nil {
			return err
		}
		if closeToken != json.Delim('}') {
			return errors.New("object is not closed")
		}
	case '[':
		for decoder.More() {
			if err := walkMigrationJSONValue(decoder); err != nil {
				return err
			}
		}
		closeToken, err := decoder.Token()
		if err != nil {
			return err
		}
		if closeToken != json.Delim(']') {
			return errors.New("array is not closed")
		}
	default:
		return errors.New("invalid JSON delimiter")
	}
	return nil
}

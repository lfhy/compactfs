package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

const (
	hashicorpTargetStatusFormat        = "compactfs-hashicorp-target-status"
	hashicorpTargetStatusFormatVersion = uint32(1)
	maxHashicorpTargetStatusBytes      = int64(1 << 20)
)

// migrationAuthorityTargetStatusCommand performs one bounded, read-only
// status pass over every exact target member. It reuses the existing empty
// authority.migration.status request, so older members remain wire-compatible.
// The result is observation only: it never opens a process, fences a writer,
// changes activation, or grants serving.
type migrationAuthorityTargetStatusCommand struct {
	targetManifest   string
	endpoints        string
	adminConfig      string
	authorityService string
	requireActive    bool
	timeout          time.Duration
}

func (c *migrationAuthorityTargetStatusCommand) Init(args ...string) error {
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-target-status", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority_target_status"
	f.StringConfigVar(&c.targetManifest, "target-manifest", group, "target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.endpoints, "endpoints", group, "endpoints", "", "canonical JSON map of target member IDs to HTTP(S) control origins")
	f.StringConfigVar(&c.adminConfig, "admin-config", group, "admin_config", "", "admin cluster identity config used only for authenticated status RPC")
	f.StringConfigVar(&c.authorityService, "authority-service", group, "authority_service", "", "HashiCorp product service: meta or auth")
	f.BoolConfigVar(&c.requireActive, "require-active", group, "require_active", true, "require every observed member to report Active=true; set false only for held diagnostics")
	f.DurationConfigVar(&c.timeout, "timeout", group, "timeout", 30*time.Second, "bounded status readback timeout")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-target-status does not accept positional arguments")
	}
	if strings.TrimSpace(c.targetManifest) == "" || strings.TrimSpace(c.endpoints) == "" || strings.TrimSpace(c.adminConfig) == "" {
		return errors.New("migration-authority-target-status requires target manifest, endpoints and admin config")
	}
	if c.authorityService != "meta" && c.authorityService != "auth" {
		return errors.New("migration-authority-target-status authority service must be meta or auth")
	}
	if c.timeout <= 0 {
		return errors.New("migration-authority-target-status timeout must be positive")
	}
	return nil
}

func (c *migrationAuthorityTargetStatusCommand) Run(...string) error {
	return c.run(os.Stdout)
}

type migrationAuthorityTargetStatusResult struct {
	Format            string                                    `json:"format"`
	FormatVersion     uint32                                    `json:"format_version"`
	AuthorityService  string                                    `json:"authority_service"`
	TargetMigrationID string                                    `json:"target_migration_id"`
	TargetDigest      string                                    `json:"target_digest"`
	RequireActive     bool                                      `json:"require_active"`
	Members           []authority.HashiCorpMemberStatusReadback `json:"members"`
}

func (c *migrationAuthorityTargetStatusCommand) run(output io.Writer) error {
	target, err := authority.LoadHashiCorpTargetManifest(conf.ExpandUser(c.targetManifest))
	if err != nil {
		return fmt.Errorf("target manifest: %w", err)
	}
	endpoints, err := loadHashiCorpInitializationEndpoints(conf.ExpandUser(c.endpoints))
	if err != nil {
		return fmt.Errorf("endpoints: %w", err)
	}
	if err := validateHashiCorpTargetStatusEndpoints(target, endpoints); err != nil {
		return err
	}
	adminPath := conf.ExpandUser(c.adminConfig)
	if err := rejectServerPathSymlinks(adminPath); err != nil {
		return fmt.Errorf("admin-config path: %w", err)
	}
	admin, err := cluster.LoadConfig(adminPath)
	if err != nil {
		return fmt.Errorf("admin-config: %w", err)
	}
	if admin.Role != "admin" {
		return errors.New("admin-config requires admin credentials")
	}
	if admin.ClusterID != target.ClusterID {
		return fmt.Errorf("admin-config cluster %q differs from target cluster %q", admin.ClusterID, target.ClusterID)
	}
	rpc := admin.RPCConfig()
	rpc.NodeID = c.authorityService
	rpc.MaxMessageBytes = 64 << 10
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	readbacks, err := readHashiCorpTargetStatuses(ctx, target, endpoints, rpc, c.authorityService, c.requireActive)
	if err != nil {
		return err
	}
	result := migrationAuthorityTargetStatusResult{Format: hashicorpTargetStatusFormat, FormatVersion: hashicorpTargetStatusFormatVersion, AuthorityService: c.authorityService, TargetMigrationID: target.MigrationID, TargetDigest: target.TargetDigest, RequireActive: c.requireActive, Members: readbacks}
	return writeHashiCorpTargetStatus(output, result)
}

func writeHashiCorpTargetStatus(output io.Writer, result migrationAuthorityTargetStatusResult) error {
	if output == nil {
		return errors.New("target status output is nil")
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	if int64(len(raw)) > maxHashicorpTargetStatusBytes {
		return fmt.Errorf("target status result exceeds %d bytes", maxHashicorpTargetStatusBytes)
	}
	encoded := append(raw, '\n')
	n, err := output.Write(encoded)
	if err == nil && n != len(encoded) {
		return io.ErrShortWrite
	}
	return err
}

// readHashiCorpTargetStatuses performs one authenticated status request per
// fixed target member. It is intentionally sequential and bounded: a missing
// member fails the complete set rather than being treated as a partial quorum.
func readHashiCorpTargetStatuses(ctx context.Context, target authority.HashiCorpTargetManifest, endpoints map[string]string, rpc cluster.RPCClientConfig, service string, requireActive bool) ([]authority.HashiCorpMemberStatusReadback, error) {
	if ctx == nil {
		return nil, errors.New("target status context is nil")
	}
	if service != "meta" && service != "auth" {
		return nil, errors.New("target status authority service must be meta or auth")
	}
	if err := validateHashiCorpTargetStatusEndpoints(target, endpoints); err != nil {
		return nil, err
	}
	statuses := make(map[string]authority.Status, len(target.Members))
	for _, member := range target.Members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		endpoint, err := hashicorpTargetStatusEndpoint(endpoints[member.NodeID], service)
		if err != nil {
			return nil, fmt.Errorf("member %s endpoint: %w", member.NodeID, err)
		}
		client, err := cluster.DialRPC(ctx, endpoint, rpc)
		if err != nil {
			return nil, fmt.Errorf("member %s dial: %w", member.NodeID, err)
		}
		var result authority.MigrationAdminResult
		callErr := client.Call(ctx, authority.MethodMigrationStatus, struct{}{}, &result)
		closeErr := client.Close()
		if err := errors.Join(callErr, closeErr); err != nil {
			return nil, fmt.Errorf("member %s status: %w", member.NodeID, err)
		}
		if err := authority.ValidateHashiCorpMemberStatusWithOptions(target, member, result.Status, true, requireActive); err != nil {
			return nil, fmt.Errorf("member %s status readback: %w", member.NodeID, err)
		}
		statuses[member.NodeID] = result.Status
	}
	return authority.ValidateHashiCorpMemberStatusSetWithOptions(target, statuses, true, requireActive)
}

func validateHashiCorpTargetStatusEndpoints(target authority.HashiCorpTargetManifest, endpoints map[string]string) error {
	if len(endpoints) != len(target.Members) {
		return errors.New("target status endpoints must match the exact target member set")
	}
	seen := make(map[string]struct{}, len(endpoints))
	for _, member := range target.Members {
		endpoint, ok := endpoints[member.NodeID]
		if !ok || strings.TrimSpace(endpoint) != endpoint {
			return fmt.Errorf("target status endpoint missing for %s", member.NodeID)
		}
		u, err := url.Parse(endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" || u.Opaque != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/") {
			return fmt.Errorf("target status endpoint for %s must be an HTTP(S) origin", member.NodeID)
		}
		origin := strings.ToLower(u.Scheme + "://" + u.Host)
		if _, ok := seen[origin]; ok {
			return errors.New("target status endpoints must be unique")
		}
		seen[origin] = struct{}{}
	}
	return nil
}

func hashicorpTargetStatusEndpoint(origin, service string) (string, error) {
	if service == "auth" {
		return clusterruntime.AuthControlEndpoint(origin)
	}
	return clusterruntime.ControlEndpoint(origin)
}

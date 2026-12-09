package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"

	lfhflag "github.com/lfhy/flag"
)

// membershipCertificateCommand performs one node-local mTLS leaf rotation.
// The operator must first install the exact version 2 double-pin plan on every
// voter; this command then sends the new certificate and key to one explicitly
// named Meta control endpoint. It never fans out, because every node owns a
// different leaf. The returned fingerprint is checked against the submitted
// leaf so a stale or partial server state cannot be reported as success.
type membershipCertificateCommand struct {
	config, server, certificate, key, plan, approvalToken string
	timeout                                               time.Duration
}

func (c *membershipCertificateCommand) Init(args ...string) error {
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server membership-certificate", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "membership_certificate", "credentials", "", "admin role JSON")
	f.StringConfigVar(&c.server, "server", "membership_certificate", "server", "", "exact Meta control URL for this node")
	f.StringConfigVar(&c.certificate, "certificate", "membership_certificate", "certificate", "", "PEM certificate chain containing the replacement leaf")
	f.StringConfigVar(&c.key, "private-key", "membership_certificate", "private_key", "", "PEM private key; must not be group/world accessible")
	f.StringConfigVar(&c.plan, "plan", "membership_certificate", "plan", "", "canonical version 2 membership-plan.json with the old+new overlap")
	f.StringConfigVar(&c.approvalToken, "approval-token", "membership_certificate", "approval_token", "", "two-principal approval token when membership approval mode is required")
	f.DurationConfigVar(&c.timeout, "timeout", "membership_certificate", "timeout", 2*time.Minute, "whole RPC deadline")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server membership-certificate does not accept positional arguments")
	}
	if c.config == "" || c.server == "" || c.certificate == "" || c.key == "" || c.plan == "" {
		return errors.New("server membership-certificate requires --cluster-config, --server, --certificate, --private-key and --plan")
	}
	if c.timeout <= 0 {
		return errors.New("server membership-certificate requires a positive timeout")
	}
	if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
		return err
	}
	return nil
}

func (c *membershipCertificateCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *membershipCertificateCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("membership certificate rotation requires admin credentials")
	}
	endpoint, err := clusterruntime.ControlEndpoint(c.server)
	if err != nil {
		return err
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(conf.ExpandUser(c.plan))
	if err != nil {
		return fmt.Errorf("load rotation plan: %w", err)
	}
	if plan == nil {
		return errors.New("membership certificate rotation requires an existing plan file")
	}
	if plan.Version != 2 || len(plan.PeerCertificateSets) == 0 {
		return errors.New("membership certificate rotation requires a version 2 old+new certificate-set plan")
	}
	certPEM, keyPEM, err := readMembershipCertificateMaterial(conf.ExpandUser(c.certificate), conf.ExpandUser(c.key))
	if err != nil {
		return err
	}
	defer clear(keyPEM)
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return fmt.Errorf("parse certificate material: %w", err)
	}
	if len(pair.Certificate) == 0 {
		return errors.New("certificate material contains no leaf")
	}
	sum := sha256.Sum256(pair.Certificate[0])
	wantFingerprint := hex.EncodeToString(sum[:])

	rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
	if err != nil {
		return fmt.Errorf("dial Meta control: %w", err)
	}
	defer rpc.Close()
	var result metaAuthorityMembershipResult
	request := metaAuthorityMembershipCertificateRequest{
		Plan: *plan, CertificatePEM: certPEM, PrivateKeyPEM: keyPEM, ApprovalToken: c.approvalToken,
	}
	if err := rpc.Call(ctx, "authority.membership.certificate", request, &result); err != nil {
		return err
	}
	if result.PlanDigest != plan.Digest || result.PlanRevision != plan.Revision {
		return fmt.Errorf("rotation response plan %d/%s does not match submitted %d/%s",
			result.PlanRevision, result.PlanDigest, plan.Revision, plan.Digest)
	}
	if result.CertificateFingerprint != wantFingerprint {
		return fmt.Errorf("rotation response fingerprint %q does not match submitted leaf %q",
			result.CertificateFingerprint, wantFingerprint)
	}
	encoder := json.NewEncoder(output)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}

const (
	maxMembershipCertificatePEM = 1 << 20
	maxMembershipPrivateKeyPEM  = 256 << 10
)

func readMembershipCertificateMaterial(certificatePath, keyPath string) ([]byte, []byte, error) {
	certPEM, err := readBoundedRegularFile(certificatePath, maxMembershipCertificatePEM)
	if err != nil {
		return nil, nil, fmt.Errorf("read certificate: %w", err)
	}
	keyInfo, err := os.Stat(keyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read private key: %w", err)
	}
	if !keyInfo.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("private key %q is not a regular file", keyPath)
	}
	if keyInfo.Size() > maxMembershipPrivateKeyPEM {
		return nil, nil, fmt.Errorf("private key exceeds %d bytes", maxMembershipPrivateKeyPEM)
	}
	if keyInfo.Mode().Perm()&0o077 != 0 {
		return nil, nil, fmt.Errorf("private key %q is group/world accessible (mode %04o)", keyPath, keyInfo.Mode().Perm())
	}
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read private key: %w", err)
	}
	return certPEM, keyPEM, nil
}

func readBoundedRegularFile(path string, limit int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%q is not a regular file", path)
	}
	if info.Size() > limit {
		return nil, fmt.Errorf("file exceeds %d bytes", limit)
	}
	return os.ReadFile(path)
}

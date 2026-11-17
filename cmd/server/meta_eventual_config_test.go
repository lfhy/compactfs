package server

import (
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
	lfhflag "github.com/lfhy/flag"
)

func parseEventualMetaOptions(t *testing.T, args ...string) *eventualMetaOptions {
	t.Helper()
	flags := lfhflag.NewFlagSet("eventual-meta-test", lfhflag.ContinueOnError)
	options := bindEventualMetaFlags(flags)
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	return options
}

func eventualMetaIdentityConfig() cluster.Config {
	secret := strings.Repeat("r", 32)
	return cluster.Config{
		Role: "meta", ClusterID: "cluster-1", Incarnation: "incarnation-1", MetaNodeID: "control-meta", AuthEpoch: 7,
		ReplicaAccessKeyID: "replica-ak", ReplicaSecretAccessKey: secret,
		Identities: map[string]cluster.Identity{"replica-ak": {Principal: "home-source", SecretAccessKey: secret, Roles: []string{"meta"}}},
	}
}

func TestEventualMetaDefaultsAndValidation(t *testing.T) {
	defaults := parseEventualMetaOptions(t)
	if defaults.enabled() || defaults.consistency != "strict" || defaults.replicaOnly || defaults.replicaID != "" || defaults.replicaPeers != "" || defaults.backlogBytes != 256<<20 || defaults.retry != time.Second || defaults.timeout != 10*time.Second || defaults.snapshotTimeout != 10*time.Minute || defaults.snapshotBytes != 1<<30 {
		t.Fatalf("unexpected defaults: %+v", defaults)
	}
	if err := defaults.Validate(); err != nil {
		t.Fatal(err)
	}
	const homePeer = "--replica-peers=copy@http://example.test"
	for _, args := range [][]string{
		{"--meta-consistency=unknown"},
		{"--replica-only"},
		{"--replica-id=copy"},
		{"--replica-peers=copy@http://example.test"},
		{"--replica-backlog-bytes=1"},
		{"--replica-retry=2s"},
		{"--replica-timeout=2s"},
		{"--replica-snapshot-timeout=2s"},
		{"--replica-snapshot-bytes=1000"},
		{"--meta-consistency=eventual", "--replica-only"},
		{"--meta-consistency=eventual"},
		{"--meta-consistency=eventual", "--replica-id=copy"},
		{"--meta-consistency=eventual", "--replica-only", "--replica-id=copy", "--replica-peers=other@http://example.test"},
		{"--meta-consistency=eventual", homePeer, "--replica-backlog-bytes=0"},
		{"--meta-consistency=eventual", homePeer, "--replica-retry=0s"},
		{"--meta-consistency=eventual", homePeer, "--replica-retry=-1s"},
		{"--meta-consistency=eventual", homePeer, "--replica-timeout=0s"},
		{"--meta-consistency=eventual", homePeer, "--replica-snapshot-timeout=0s"},
		{"--meta-consistency=eventual", homePeer, "--replica-snapshot-bytes=0"},
		{"--meta-consistency=eventual", homePeer, "--replica-snapshot-bytes=1099511627777"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			if err := parseEventualMetaOptions(t, args...).Validate(); err == nil {
				t.Fatalf("invalid options accepted: %v", args)
			}
		})
	}
	for _, args := range [][]string{
		{"--replica-only=false", "--replica-backlog-bytes=268435456", "--replica-retry=1s", "--replica-timeout=10s"},
		{"--meta-consistency=eventual", homePeer},
		{"--meta-consistency=eventual", "--replica-only", "--replica-id=copy"},
	} {
		if err := parseEventualMetaOptions(t, args...).Validate(); err != nil {
			t.Fatalf("valid options %v: %v", args, err)
		}
	}
}

func TestEventualMetaServiceTOMLLayersAndCLIOverride(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "config.toml"), "[meta.replication]\nconsistency='eventual'\nbacklog_bytes=1048576\nsnapshot_bytes=2097152\nsnapshot_timeout='2m'\nretry='3s'\ntimeout='4s'\n")
	serviceConfigWrite(t, filepath.Join(directory, "meta.toml"), "[meta.replication]\nretry='5s'\n")
	serviceConfigWrite(t, filepath.Join(directory, "meta-7410.toml"), "[meta.replication]\ntimeout='6s'\n")
	explicit := filepath.Join(t.TempDir(), "selected.toml")
	serviceConfigWrite(t, explicit, "[meta.replication]\npeers='copy@https://example.test/prefix/'\nretry='7s'\n")
	flags, service, err := conf.ServiceFlagSet("meta", 7410)
	if err != nil {
		t.Fatal(err)
	}
	options := bindEventualMetaFlags(flags)
	if err := service.Parse(flags, []string{"-c", explicit, "--replica-timeout=8s"}); err != nil {
		t.Fatal(err)
	}
	if !options.enabled() || options.backlogBytes != 1<<20 || options.retry != 7*time.Second || options.timeout != 8*time.Second || options.replicaPeers != "copy@https://example.test/prefix/" || options.snapshotBytes != 2<<20 || options.snapshotTimeout != 2*time.Minute {
		t.Fatalf("replication TOML/CLI precedence lost: %+v", options)
	}
	if err := options.Validate(); err != nil {
		t.Fatal(err)
	}
	serviceConfigWrite(t, explicit, "[meta.replication]\nreplica_only=true\nreplica_id='copy'\n")
	flags, service, err = conf.ServiceFlagSet("meta", 7410)
	if err != nil {
		t.Fatal(err)
	}
	options = bindEventualMetaFlags(flags)
	if err := service.Parse(flags, []string{"-c", explicit, "--replica-only=false", "--replica-id=", "--replica-peers=copy@http://example.test"}); err != nil {
		t.Fatal(err)
	}
	if options.replicaOnly || options.replicaID != "" {
		t.Fatalf("CLI did not override replica-only TOML: %+v", options)
	}
	if err := options.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestEventualMetaPeerParsing(t *testing.T) {
	options := parseEventualMetaOptions(t, "--meta-consistency=eventual", "--replica-peers=one@http://one.test/base///, two@https://two.test/prefix/,three@ws://three.test/,four@wss://four.test/tenant")
	got, err := options.Peers("home")
	want := []eventualMetaPeer{{ID: "one", URL: "http://one.test/base"}, {ID: "two", URL: "https://two.test/prefix"}, {ID: "three", URL: "ws://three.test"}, {ID: "four", URL: "wss://four.test/tenant"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("peers=%+v err=%v", got, err)
	}
	for _, value := range []string{
		"missing-url", "@http://one.test", "copy@", "copy@ftp://one.test", "copy@http:///path", "copy@http://user:secret@one.test",
		"copy@http://one.test?token=value", "copy@http://one.test#fragment", "copy@http://one.test,", "copy@http://one.test,copy@http://two.test", "home@http://one.test",
		"bad/id@http://one.test", "bad\\id@http://one.test", strings.Repeat("a", 129) + "@http://one.test",
	} {
		t.Run(value, func(t *testing.T) {
			o := parseEventualMetaOptions(t, "--meta-consistency=eventual", "--replica-peers="+value)
			if _, err := o.Peers("home"); err == nil {
				t.Fatalf("invalid peers accepted: %q", value)
			}
		})
	}
	var peers []string
	for i := range 32 {
		peers = append(peers, fmt.Sprintf("copy-%d@http://copy-%d.test", i, i))
	}
	options.replicaPeers = strings.Join(peers[:31], ",")
	if got, err := options.Peers("home"); err != nil || len(got) != 31 {
		t.Fatalf("31 peers rejected: %d %v", len(got), err)
	}
	options.replicaPeers = strings.Join(peers, ",")
	if _, err := options.Peers("home"); err == nil {
		t.Fatal("32 peers accepted")
	}
}

func TestEventualMetaHomeAndRPCCredentials(t *testing.T) {
	options := parseEventualMetaOptions(t, "--meta-consistency=eventual", "--replica-peers=copy@http://example.test", "--replica-backlog-bytes=4096")
	cfg := eventualMetaIdentityConfig()
	home, err := options.HomeConfig(cfg)
	want := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "incarnation-1", HomeEpoch: "eventual/incarnation-1/home-source/7", MaxPendingBytes: 4096}
	if err != nil || home != want {
		t.Fatalf("Home=%+v err=%v", home, err)
	}
	principal, err := options.SourcePrincipal(cfg)
	if err != nil || principal != "home-source" {
		t.Fatalf("source=%q err=%v", principal, err)
	}
	rpc, err := options.RPCConfig(cfg)
	if err != nil || rpc.ClusterID != cfg.ClusterID || rpc.NodeID != cfg.MetaNodeID || rpc.AccessKeyID != cfg.ReplicaAccessKeyID || rpc.SecretAccessKey != cfg.ReplicaSecretAccessKey || rpc.SecurityToken != "" {
		t.Fatalf("dedicated Replica RPC credentials not selected: %+v %v", rpc, err)
	}
	cfg.AuthEpoch++
	if next, err := options.HomeConfig(cfg); err != nil || next.HomeEpoch == home.HomeEpoch {
		t.Fatalf("AuthEpoch did not change Home generation: %+v %v", next, err)
	}
	cfg = eventualMetaIdentityConfig()
	cfg.Incarnation = "incarnation-2"
	if next, err := options.HomeConfig(cfg); err != nil || next.HomeEpoch == home.HomeEpoch {
		t.Fatalf("Incarnation did not change Home epoch: %+v %v", next, err)
	}
	cfg = eventualMetaIdentityConfig()
	cfg.ReplicaID = "home-source"
	if _, err := options.HomeConfig(cfg); err != nil {
		t.Fatalf("matching physical source ID rejected: %v", err)
	}
	for name, change := range map[string]func(*cluster.Config){
		"wrong role":          func(c *cluster.Config) { c.Role = "client" },
		"missing cluster":     func(c *cluster.Config) { c.ClusterID = "" },
		"missing node":        func(c *cluster.Config) { c.MetaNodeID = "" },
		"missing key":         func(c *cluster.Config) { c.ReplicaAccessKeyID = "other" },
		"short secret":        func(c *cluster.Config) { c.ReplicaSecretAccessKey = "short" },
		"different secret":    func(c *cluster.Config) { c.ReplicaSecretAccessKey = strings.Repeat("x", 32) },
		"different source ID": func(c *cluster.Config) { c.ReplicaID = "another-home" },
		"user role": func(c *cluster.Config) {
			c.Identities[c.ReplicaAccessKeyID] = cluster.Identity{Principal: "home", SecretAccessKey: c.ReplicaSecretAccessKey, Roles: []string{"meta", "client"}}
		},
		"extra role": func(c *cluster.Config) {
			c.Identities[c.ReplicaAccessKeyID] = cluster.Identity{Principal: "home", SecretAccessKey: c.ReplicaSecretAccessKey, Roles: []string{"meta", "admin"}}
		},
		"namespace scope": func(c *cluster.Config) {
			identity := c.Identities[c.ReplicaAccessKeyID]
			identity.NamespaceID = "tenant"
			c.Identities[c.ReplicaAccessKeyID] = identity
		},
		"invalid source": func(c *cluster.Config) {
			identity := c.Identities[c.ReplicaAccessKeyID]
			identity.Principal = "home/ambiguous"
			c.Identities[c.ReplicaAccessKeyID] = identity
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := eventualMetaIdentityConfig()
			change(&cfg)
			if _, err := options.HomeConfig(cfg); err == nil {
				t.Fatal("invalid Home source identity accepted")
			}
			if _, err := options.RPCConfig(cfg); err == nil {
				t.Fatal("invalid source RPC credentials accepted")
			}
		})
	}
	for _, incarnation := range []string{"", strings.Repeat("x", 257), "control\ncharacter", string([]byte{0xff})} {
		cfg := eventualMetaIdentityConfig()
		cfg.Incarnation = incarnation
		if _, err := options.HomeConfig(cfg); err == nil {
			t.Fatalf("invalid Home incarnation accepted: %q", incarnation)
		}
	}
	for _, authEpoch := range []uint64{7, ^uint64(0)} {
		cfg := eventualMetaIdentityConfig()
		cfg.AuthEpoch = authEpoch
		maximum := 256 - len(fmt.Sprintf("eventual//home-source/%d", authEpoch))
		cfg.Incarnation = strings.Repeat("i", maximum)
		if boundary, err := options.HomeConfig(cfg); err != nil || len(boundary.HomeEpoch) != 256 {
			t.Fatalf("256-byte Home epoch rejected: bytes=%d err=%v", len(boundary.HomeEpoch), err)
		}
		cfg.Incarnation += "i"
		if _, err := options.HomeConfig(cfg); err == nil {
			t.Fatal("257-byte Home epoch accepted")
		}
	}
	options.replicaPeers = "home-source@http://example.test"
	if _, err := options.HomeConfig(eventualMetaIdentityConfig()); err == nil {
		t.Fatal("Home accepted itself as a peer")
	}
	options = parseEventualMetaOptions(t, "--meta-consistency=eventual", "--replica-only", "--replica-id=home-source")
	if _, err := options.HomeConfig(eventualMetaIdentityConfig()); err == nil {
		t.Fatal("replica target accepted the source identity")
	}
	options.replicaID = "independent-copy"
	if _, err := options.HomeConfig(eventualMetaIdentityConfig()); err != nil {
		t.Fatalf("independent replica target rejected: %v", err)
	}
}

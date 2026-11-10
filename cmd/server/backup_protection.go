package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/namespace"

	lfhflag "github.com/lfhy/flag"
)

var backupProtectionLifecycleBucket = []byte("\x00compactfs-backup-lifecycle-v1")

type backupProtectionConfig struct {
	Engine     meta.Engine
	Serial     *sync.Mutex
	Namespaces func() []string
	Protect    func(context.Context, string, clusterstore.GCRoots) error
	MaxPins    int
}
type backupProtectionManager struct {
	cfg    backupProtectionConfig
	mu     sync.Mutex
	active map[string]bool
}
type backupProtectionRecord struct {
	Version    int       `json:"version"`
	ID         string    `json:"id"`
	BackendID  string    `json:"backend_id,omitempty"`
	Key        string    `json:"key,omitempty"`
	Digest     string    `json:"digest,omitempty"`
	ManifestID string    `json:"manifest_protection_id,omitempty"`
	Namespaces []string  `json:"namespaces"`
	Created    time.Time `json:"created"`
	Finished   bool      `json:"finished"`
	Published  bool      `json:"published"`
}
type backupProtectionReport struct {
	PinID     string `json:"pin_id,omitempty"`
	Next      string `json:"next,omitempty"`
	Scanned   int    `json:"scanned"`
	Protected int    `json:"protected"`
	Released  int    `json:"released"`
	Active    int    `json:"active"`
	Ambiguous int    `json:"ambiguous"`
	Retained  int    `json:"retained"`
}

func newBackupProtectionManager(cfg backupProtectionConfig) (*backupProtectionManager, error) {
	if cfg.Engine == nil || cfg.Serial == nil || cfg.Namespaces == nil || cfg.Protect == nil {
		return nil, errors.New("backup protection requires shared metadata, maintenance serialization, namespaces and root protection")
	}
	if cfg.MaxPins == 0 {
		cfg.MaxPins = 10000
	}
	if cfg.MaxPins < 1 || cfg.MaxPins > 100000 {
		return nil, errors.New("invalid backup protection bound")
	}
	return &backupProtectionManager{cfg: cfg, active: map[string]bool{}}, nil
}

func validBackupPin(id string) bool {
	if id == "" || len(id) > 128 || id == "." || id == ".." {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}
func (m *backupProtectionManager) namespaces() ([]string, error) {
	seen := map[string]bool{"": true}
	for _, id := range m.cfg.Namespaces() {
		if !namespace.ValidID(id) {
			return nil, errors.New("invalid backup protection namespace")
		}
		seen[id] = true
	}
	if len(seen) > 64 {
		return nil, errors.New("too many backup protection namespaces")
	}
	result := make([]string, 0, len(seen))
	for id := range seen {
		result = append(result, id)
	}
	sort.Strings(result)
	return result, nil
}
func decodeBackupProtection(key, value []byte) (record backupProtectionRecord, err error) {
	if len(value) > 16<<10 || json.Unmarshal(value, &record) != nil || record.Version != 1 || record.ID != string(key) || !validBackupPin(record.ID) || record.Created.IsZero() || len(record.Namespaces) == 0 || len(record.Namespaces) > 64 || len(record.BackendID) > 4096 || len(record.Key) > 4096 {
		return record, errors.New("invalid backup protection lifecycle record")
	}
	previous := ""
	for i, id := range record.Namespaces {
		if !namespace.ValidID(id) || i > 0 && id <= previous {
			return record, errors.New("invalid backup protection namespace list")
		}
		previous = id
	}
	if record.Namespaces[0] != "" || record.Key != "" && (record.BackendID == "" || chunk.ValidateHash(record.Digest) != nil) {
		return record, errors.New("incomplete backup protection location")
	}
	if record.Key == "" && (record.Published || record.Digest != "" || record.ManifestID != "") {
		return record, errors.New("published backup protection has no manifest binding")
	}
	return record, nil
}
func (m *backupProtectionManager) records(ctx context.Context) ([]backupProtectionRecord, error) {
	var records []backupProtectionRecord
	err := m.cfg.Engine.View(ctx, func(tx meta.ReadTx) error {
		return tx.ForEach(backupProtectionLifecycleBucket, nil, func(key, value []byte) error {
			if len(records) == m.cfg.MaxPins {
				return errors.New("backup protection lifecycle limit reached")
			}
			r, err := decodeBackupProtection(key, value)
			if err != nil {
				return err
			}
			records = append(records, r)
			return ctx.Err()
		})
	})
	return records, err
}
func (m *backupProtectionManager) record(ctx context.Context, id string) (backupProtectionRecord, error) {
	var record backupProtectionRecord
	err := m.cfg.Engine.View(ctx, func(tx meta.ReadTx) error {
		b, err := tx.Get(backupProtectionLifecycleBucket, []byte(id))
		if err == nil {
			record, err = decodeBackupProtection([]byte(id), b)
		}
		return err
	})
	return record, err
}
func (m *backupProtectionManager) save(ctx context.Context, record backupProtectionRecord) error {
	b, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if _, err := decodeBackupProtection([]byte(record.ID), b); err != nil {
		return err
	}
	return m.cfg.Engine.Update(ctx, func(tx meta.Tx) error { return tx.Put(backupProtectionLifecycleBucket, []byte(record.ID), b) })
}

// Begin is called by the capture source while it already holds Serial and its
// file quiesce. The persistent record precedes object pins and private images.
// A restarted process retains unfinished records; it never guesses that a remote
// publisher stopped merely because this process has no matching active entry.
func (m *backupProtectionManager) Begin(ctx context.Context, id string) error {
	if !validBackupPin(id) {
		return errors.New("invalid backup protection ID")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	records, err := m.records(ctx)
	if err != nil {
		return err
	}
	if len(records) >= m.cfg.MaxPins {
		return errors.New("backup protection lifecycle limit reached")
	}
	for _, record := range records {
		if record.ID == id {
			return errors.New("backup protection ID already exists")
		}
	}
	namespaces, err := m.namespaces()
	if err != nil {
		return err
	}
	if err = m.save(ctx, backupProtectionRecord{Version: 1, ID: id, Namespaces: namespaces, Created: time.Now().UTC()}); err == nil {
		m.active[id] = true
	}
	return err
}

func (m *backupProtectionManager) locked(ctx context.Context, fn func() error) error {
	unlock, err := acquireMaintenanceSerial(ctx, m.cfg.Serial)
	if err != nil {
		return err
	}
	defer unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	return fn()
}
func validateProtectionStore(store clusterbackup.Store, identity string) error {
	if store.Backend == nil || identity == "" || len(identity) > 4096 || strings.ContainsAny(identity, "\x00\r\n") {
		return errors.New("exact backup backend identity required")
	}
	return nil
}
func backupProtectionRoots(info clusterbackup.Info) clusterstore.GCRoots {
	result := clusterstore.GCRoots{Generation: "backup:" + info.Manifest.Header.ProtectionID}
	for _, object := range info.Manifest.Objects {
		result.Descriptors = append(result.Descriptors, object.Record.Descriptor)
	}
	return result
}

func (m *backupProtectionManager) Hooks(store clusterbackup.Store, identity string) (*clusterbackup.Hooks, error) {
	if err := validateProtectionStore(store, identity); err != nil {
		return nil, err
	}
	return &clusterbackup.Hooks{BeforePublish: func(ctx context.Context, info clusterbackup.Info) error {
		return m.locked(ctx, func() error {
			id := info.Manifest.Header.ProtectionID
			record, err := m.record(ctx, id)
			if err != nil || !m.active[id] {
				return errors.New("backup upload has no active persistent protection")
			}
			if record.Key != "" && (record.Key != info.Key || record.BackendID != identity || record.Digest != info.XXH3) {
				return errors.New("backup protection is already bound to another manifest")
			}
			record.BackendID, record.Key, record.Digest, record.ManifestID = identity, info.Key, info.XXH3, id
			if err = m.save(ctx, record); err != nil {
				return err
			}
			// Capture already protected current/history references under its
			// freeze. This idempotent expansion also checks the final manifest.
			return m.cfg.Protect(ctx, id, backupProtectionRoots(info))
		})
	}, AfterPrune: func(ctx context.Context, info clusterbackup.Info) error {
		return m.locked(ctx, func() error {
			if err := confirmBackupMissing(ctx, store.Backend, info.Key); err != nil {
				return err
			}
			records, err := m.records(ctx)
			if err != nil {
				return err
			}
			for _, record := range records {
				if record.BackendID != identity || record.Key != info.Key || record.Digest != info.XXH3 {
					continue
				}
				if m.active[record.ID] || !record.Finished {
					continue // An unfinished/unknown publisher is conservatively retained.
				}
				if err := m.release(ctx, record); err != nil {
					return err
				}
			}
			return nil
		})
	}, Finish: func(ctx context.Context, id string, published bool) error {
		// Always end current-process activity, even if recording completion fails.
		m.mu.Lock()
		delete(m.active, id)
		m.mu.Unlock()
		return m.locked(ctx, func() error {
			record, err := m.record(ctx, id)
			if err != nil {
				return err
			}
			record.Finished, record.Published = true, record.Published || published
			if record.BackendID == "" {
				record.BackendID = identity
			}
			return m.save(ctx, record)
		})
	}}, nil
}

func confirmBackupMissing(ctx context.Context, store backend.Backend, key string) error {
	if _, err := store.Stat(ctx, key); !errors.Is(err, backend.ErrNotFound) {
		if err == nil {
			err = errors.New("backup manifest is present; retaining protection")
		}
		return err
	}
	reader, err := store.Get(ctx, key)
	if reader != nil {
		_ = reader.Close()
	}
	if !errors.Is(err, backend.ErrNotFound) {
		if err == nil {
			err = errors.New("backup manifest can still be read; retaining protection")
		}
		return err
	}
	return nil
}

// release runs under Serial. Partial metadata failure leaves the lifecycle
// record for an idempotent retry. A pin may cover more scopes than its selected
// manifest because namespace backup capture first froze the complete cluster.
func (m *backupProtectionManager) release(ctx context.Context, record backupProtectionRecord) error {
	for _, namespace := range record.Namespaces {
		scope, err := meta.Scope(m.cfg.Engine, namespace)
		if err != nil {
			return err
		}
		var keys [][]byte
		if err := scope.View(ctx, func(tx meta.ReadTx) error {
			return tx.ForEach(backupProtectionBucket, []byte(record.ID+"/"), func(key, _ []byte) error {
				if len(keys) == 100000 {
					return errors.New("backup protection object limit reached")
				}
				keys = append(keys, append([]byte(nil), key...))
				return ctx.Err()
			})
		}); err != nil {
			return err
		}
		for start := 0; start < len(keys); start += 256 {
			batch := keys[start:min(start+256, len(keys))]
			if err := scope.Update(ctx, func(tx meta.Tx) error {
				for _, key := range batch {
					if err := tx.Delete(backupProtectionBucket, key); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	return m.cfg.Engine.Update(ctx, func(tx meta.Tx) error { return tx.Delete(backupProtectionLifecycleBucket, []byte(record.ID)) })
}

// Protect imports existing manifests before GC is enabled. It validates the
// standalone manifest and pins every recorded descriptor; it does not claim
// that a previously lost Data replica has been repaired or validated. An
// explicit import may finish an inactive original pin recovered from a native
// checkpoint, but never rebinds it away from another physical backup location.
func (m *backupProtectionManager) Protect(ctx context.Context, store clusterbackup.Store, identity, key string) (report backupProtectionReport, result error) {
	if err := validateProtectionStore(store, identity); err != nil {
		return report, err
	}
	result = m.locked(ctx, func() error {
		info, err := store.Load(ctx, key)
		if err != nil {
			return err
		}
		id := "legacy-" + chunk.Hash([]byte(identity+"\x00"+key))
		namespaces, err := m.namespaces()
		if err != nil {
			return err
		}
		known := map[string]bool{}
		for _, namespace := range namespaces {
			known[namespace] = true
		}
		for _, object := range info.Manifest.Objects {
			if !known[object.Record.Descriptor.NamespaceID] {
				return errors.New("backup contains an unregistered namespace; register its catalog before importing protection")
			}
		}
		var record backupProtectionRecord
		if original := info.Manifest.Header.ProtectionID; original != "" {
			candidate, lookupErr := m.record(ctx, original)
			if lookupErr == nil {
				if m.active[original] {
					return errors.New("backup protection publisher is active; cannot complete its lifecycle")
				}
				unbound := candidate.Key == "" && (candidate.BackendID == "" || candidate.BackendID == identity)
				same := candidate.BackendID == identity && candidate.Key == key && candidate.Digest == info.XXH3 && candidate.ManifestID == original
				if unbound || same {
					id, record = original, candidate
				}
			} else if !errors.Is(lookupErr, meta.ErrNotFound) {
				return lookupErr
			}
		}
		if record.ID == "" {
			record, err = m.record(ctx, id)
		} else {
			err = nil
		}
		if errors.Is(err, meta.ErrNotFound) {
			records, listErr := m.records(ctx)
			if listErr != nil {
				return listErr
			}
			if len(records) >= m.cfg.MaxPins {
				return errors.New("backup protection lifecycle limit reached")
			}
			record = backupProtectionRecord{Version: 1, ID: id, Created: time.Now().UTC(), Namespaces: namespaces}
		} else if err != nil {
			return err
		}
		// Preserve scopes recorded by the original capture and include any
		// scopes known during this explicit import, so release covers all pins.
		scopeSet := make(map[string]bool, len(record.Namespaces)+len(namespaces))
		for _, namespace := range record.Namespaces {
			scopeSet[namespace] = true
		}
		for _, namespace := range namespaces {
			scopeSet[namespace] = true
		}
		if len(scopeSet) > 64 {
			return errors.New("imported protection namespace bound exceeded")
		}
		record.Namespaces = make([]string, 0, len(scopeSet))
		for namespace := range scopeSet {
			record.Namespaces = append(record.Namespaces, namespace)
		}
		sort.Strings(record.Namespaces)
		record.BackendID, record.Key, record.Digest, record.ManifestID = identity, key, info.XXH3, info.Manifest.Header.ProtectionID
		record.Finished, record.Published = true, true
		if err := m.save(ctx, record); err != nil {
			return err
		}
		if err := m.cfg.Protect(ctx, id, backupProtectionRoots(info)); err != nil {
			return err
		}
		report.PinID, report.Protected = id, len(info.Manifest.Objects)
		return nil
	})
	return report, result
}

// Reconcile never discards active or ambiguous publication roots, even when an
// object lookup reports missing. Only a durably finished, confirmed publication
// can be released after exact location-bound Get and Stat absence proofs.
func (m *backupProtectionManager) Reconcile(ctx context.Context, store clusterbackup.Store, identity string, limit int, after ...string) (report backupProtectionReport, result error) {
	if err := validateProtectionStore(store, identity); err != nil {
		return report, err
	}
	if limit < 1 || limit > 1000 || len(after) > 1 {
		return report, errors.New("reconcile limit must be in 1..1000")
	}
	cursor := ""
	if len(after) == 1 {
		cursor = after[0]
	}
	result = m.locked(ctx, func() error {
		records, err := m.records(ctx)
		if err != nil {
			return err
		}
		sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
		previous := cursor
		prefix := store.Prefix
		if prefix == "" {
			prefix = clusterbackup.DefaultPrefix
		}
		for _, record := range records {
			if record.ID <= cursor || record.BackendID != "" && record.BackendID != identity {
				continue
			}
			if record.Key != "" && (record.BackendID != identity || !strings.HasPrefix(record.Key, prefix+"/")) {
				continue
			}
			if report.Scanned == limit {
				report.Next = previous
				break
			}
			report.Scanned++
			previous = record.ID
			if m.active[record.ID] {
				report.Active++
				continue
			}
			if !record.Finished {
				report.Ambiguous++
				continue
			}
			if record.Key == "" {
				// BeforePublish always durably binds the key before a manifest
				// PUT. Finished without a key proves publication was never tried;
				// failed image uploads/capture may leave only private orphan images.
				if err := m.release(ctx, record); err != nil {
					return err
				}
				report.Released++
				continue
			}
			info, loadErr := store.Load(ctx, record.Key)
			if loadErr == nil {
				if info.XXH3 != record.Digest || info.Manifest.Header.ProtectionID != record.ManifestID {
					return errors.New("backup manifest differs from its protection binding")
				}
				if !record.Published {
					record.Published = true
					if err := m.save(ctx, record); err != nil {
						return err
					}
				}
				report.Retained++
				continue
			}
			if !errors.Is(loadErr, backend.ErrNotFound) {
				return loadErr
			}
			if !record.Published {
				report.Ambiguous++
				continue
			}
			if err := confirmBackupMissing(ctx, store.Backend, record.Key); err != nil {
				return err
			}
			if err := m.release(ctx, record); err != nil {
				return err
			}
			report.Released++
		}
		return nil
	})
	return report, result
}

// Credentials and session tokens never enter a protection identity. Local
// symlinks are resolved once; S3 binds endpoint, bucket and physical prefix.
func backupBackendIdentity(options storage.BackendConfig) (string, error) {
	switch options.Kind {
	case "local":
		absolute, err := filepath.Abs(conf.ExpandUser(options.Root))
		if err != nil {
			return "", err
		}
		absolute, err = filepath.EvalSymlinks(absolute)
		if err != nil {
			return "", err
		}
		return "local:" + filepath.Clean(absolute), nil
	case "s3":
		cfg := options.S3
		if err := cfg.Validate(); err != nil {
			return "", err
		}
		if cfg.URL != "" {
			location, _ := url.Parse(cfg.URL)
			cfg.Bucket, cfg.Prefix = location.Host, strings.TrimSuffix(strings.TrimPrefix(location.Path, "/"), "/")
		}
		prefix := strings.TrimSuffix(cfg.Prefix, "/")
		if prefix != "" {
			prefix = path.Clean(prefix)
		}
		endpoint := "aws"
		if cfg.Endpoint != "" {
			location, _ := url.Parse(cfg.Endpoint)
			location.Scheme, location.Host = strings.ToLower(location.Scheme), strings.ToLower(location.Host)
			endpoint = strings.TrimSuffix(location.String(), "/")
		}
		data, _ := json.Marshal(struct{ Endpoint, Bucket, Prefix string }{endpoint, cfg.Bucket, prefix})
		return "s3:" + string(data), nil
	default:
		return "", errors.New("persistent local or s3 backup location required")
	}
}

type backupProtectionRequest struct {
	clusterBackupRequest
	Key    string `json:"key,omitempty"`
	Limit  int    `json:"limit,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}

func newBackupProtectionHandler(manager *backupProtectionManager, clusterID, _ string) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		admin := false
		for _, role := range p.Roles {
			admin = admin || role == "admin"
		}
		if !admin {
			return nil, cluster.Error(cluster.CodePermissionDenied, "backup protection requires admin")
		}
		if manager == nil || method != "backup.protect" && method != "backup.protection.reconcile" {
			return nil, cluster.Error(cluster.CodeNotFound, "unknown backup protection method")
		}
		var request backupProtectionRequest
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if len(raw) > 64<<10 || decoder.Decode(&request) != nil || decoder.Decode(new(any)) != io.EOF {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid backup protection request")
		}
		options := storage.BackendConfig{Kind: request.BackendType, Root: request.BackendRoot, S3: request.S3}
		if err := options.Validate(); err != nil {
			return nil, err
		}
		objects, err := options.Open(ctx)
		if err != nil {
			return nil, err
		}
		identity, err := backupBackendIdentity(options)
		if err != nil {
			return nil, err
		}
		store := clusterbackup.Store{Backend: objects, ClusterID: clusterID, Prefix: request.Prefix}
		if method == "backup.protect" {
			return manager.Protect(ctx, store, identity, request.Key)
		}
		return manager.Reconcile(ctx, store, identity, request.Limit, request.Cursor)
	}
}

type backupProtectionCommand struct {
	gatewayOptions                              conf.GatewayOptions
	action, config, server, prefix, key, cursor string
	limit                                       int
	timeout                                     time.Duration
	backend                                     storage.BackendConfig
}

func (c *backupProtectionCommand) Init(args ...string) error {
	if len(args) == 0 || args[0] != "protect" && args[0] != "reconcile" {
		return errors.New("backup protection requires protect or reconcile")
	}
	c.action, args = args[0], args[1:]
	f := lfhflag.NewFlagSet("compactfs server backup "+c.action, lfhflag.ContinueOnError)
	config, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f.ConfigFiles(config).Name("config").Alias("c")
	c.backend.Flags(f, "cluster.backup", "")
	f.StringVar(&c.config, "cluster-config", "", "admin.json credentials")
	f.StringVar(&c.server, "server", "", "Meta/Gateway URL")
	f.StringVar(&c.prefix, "prefix", clusterbackup.DefaultPrefix, "backup manifest prefix")
	f.StringVar(&c.key, "key", "", "exact manifest key to protect")
	f.StringVar(&c.cursor, "cursor", "", "reconcile continuation cursor")
	f.IntVar(&c.limit, "limit", 128, "bounded reconcile records, 1..1000")
	f.DurationVar(&c.timeout, "timeout", time.Minute, "control RPC timeout")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 || c.config == "" || c.action == "protect" && c.key == "" || c.limit < 1 || c.limit > 1000 || c.timeout <= 0 {
		return errors.New("backup protection requires admin credentials, manifest selection and positive bounds")
	}
	if err := c.backend.Validate(); err != nil {
		return err
	}
	if c.backend.Kind != "local" && c.backend.Kind != "s3" {
		return errors.New("backup protection requires persistent local or s3 backend")
	}
	return nil
}
func (c *backupProtectionCommand) Run(...string) error {
	life, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(life, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}
func (c *backupProtectionCommand) run(ctx context.Context, out io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("backup protection requires admin credentials")
	}
	endpoint := c.server
	if endpoint == "" && c.gatewayOptions.Explicit {
		endpoint = c.gatewayOptions.Gateway
	}
	if endpoint == "" {
		endpoint = cfg.MetaServer
	}
	endpoint, err = clusterruntime.ControlEndpoint(endpoint)
	if err != nil {
		return err
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
	if err != nil {
		return err
	}
	defer rpc.Close()
	method := "backup.protect"
	if c.action == "reconcile" {
		method = "backup.protection.reconcile"
	}
	var response backupProtectionReport
	err = rpc.Call(ctx, method, backupProtectionRequest{clusterBackupRequest: clusterBackupRequest{BackendType: c.backend.Kind, BackendRoot: c.backend.Root, S3: c.backend.S3, Prefix: c.prefix}, Key: c.key, Limit: c.limit, Cursor: c.cursor}, &response)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(response)
}

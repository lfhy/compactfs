package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/fs/namespace"
)

var scopeBucketPrefix = []byte("\x00compactfs-scope-v1\x00")
var namespaceCatalogBucket = []byte("\x00compactfs-namespace-catalog-v1")
var namespaceCatalogKey = []byte("catalog")

type namespaceCatalog struct {
	Version int               `json:"version"`
	Names   map[string]string `json:"names"`
}

// Scope returns a borrowed namespace view. Every bucket in a nondefault view
// is length-prefixed with its stable ID. Updates retain the base engine's
// transaction and replication boundary; Close never closes the base engine.
// Empty ID preserves the existing default namespace's bucket layout.
func Scope(base Engine, namespaceID string) (Engine, error) {
	if base == nil || !validNamespaceID(namespaceID) {
		return nil, errors.New("metadata base and valid namespace ID required")
	}
	if _, ok := base.(scopedView); ok {
		return nil, errors.New("cannot scope an already scoped metadata engine")
	}
	durableCommit := false
	// Scope hides AsyncUpdater so Namespace takes its synchronous Update path.
	// A base that still advertises an asynchronous mutation surface cannot
	// provide core's self-contained proof that every successful Update waited
	// for native Sync, so do not forward the durable barrier capability.
	if _, asynchronous := base.(AsyncUpdater); !asynchronous {
		if capability, ok := base.(DurableReplicatedCommitter); ok {
			durableCommit = capability.DurableReplicatedCommit()
		}
	}
	scoped := &scopedEngine{base: base, prefix: namespaceScopePrefix(namespaceID), durableCommit: durableCommit}
	_, postCommit := base.(PostCommitSyncer)
	_, postCommitRange := base.(PostCommitRangeSyncer)
	if _, ok := base.(CommitAdmissionEngine); ok {
		admitted := &scopedAdmissionEngine{scopedEngine: scoped}
		if postCommitRange {
			return &scopedPostCommitRangeAdmissionEngine{scopedAdmissionEngine: admitted}, nil
		}
		if postCommit {
			return &scopedPostCommitAdmissionEngine{scopedAdmissionEngine: admitted}, nil
		}
		return admitted, nil
	}
	if postCommitRange {
		return &scopedPostCommitRangeEngine{scopedEngine: scoped}, nil
	}
	if postCommit {
		return &scopedPostCommitEngine{scopedEngine: scoped}, nil
	}
	return scoped, nil
}

func namespaceScopePrefix(namespaceID string) []byte {
	if namespaceID == "" {
		return nil
	}
	prefix := append([]byte(nil), scopeBucketPrefix...)
	prefix = binary.BigEndian.AppendUint16(prefix, uint16(len(namespaceID)))
	return append(prefix, namespaceID...)
}

func validNamespaceID(id string) bool {
	return namespace.ValidID(id)
}

type scopedEngine struct {
	base          Engine
	prefix        []byte
	durableCommit bool
}

// scopedView recognizes both the borrowed and admission-aware views without
// depending on their concrete wrapper type. The embedded form promotes the
// same identity methods, including from scopedAdmissionEngine.
type scopedView interface {
	scopedBase() Engine
	scopePrefix() []byte
}

func (s *scopedEngine) scopedBase() Engine  { return s.base }
func (s *scopedEngine) scopePrefix() []byte { return s.prefix }

// scopedAdmissionEngine is selected at construction time so a wrapper never
// advertises fencing support that its base cannot enforce.
type scopedAdmissionEngine struct{ *scopedEngine }

func (*scopedAdmissionEngine) HonorsCommitAdmission() {}

// These wrappers expose the optional operation-scoped capability only when
// the borrowed base explicitly implements it. They do not own its lifecycle.
type scopedPostCommitEngine struct{ *scopedEngine }

func (s *scopedPostCommitEngine) BeginPostCommitSync(ctx context.Context) (context.Context, func()) {
	return s.base.(PostCommitSyncer).BeginPostCommitSync(ctx)
}

type scopedPostCommitAdmissionEngine struct{ *scopedAdmissionEngine }

func (s *scopedPostCommitAdmissionEngine) BeginPostCommitSync(ctx context.Context) (context.Context, func()) {
	return s.base.(PostCommitSyncer).BeginPostCommitSync(ctx)
}

// A range capability is exposed through its own wrapper. The ordinary
// post-commit wrappers above must not invent this stronger capability for a
// base that cannot validate an exact applied batch tail.
type scopedPostCommitRangeEngine struct{ *scopedEngine }

func (s *scopedPostCommitRangeEngine) BeginPostCommitSync(ctx context.Context) (context.Context, func()) {
	return s.base.(PostCommitRangeSyncer).BeginPostCommitSync(ctx)
}

func (s *scopedPostCommitRangeEngine) ConfirmPostCommitRange(ctx context.Context, proof PostCommitRangeProof, sequence uint64) (bool, error) {
	return s.base.(PostCommitRangeSyncer).ConfirmPostCommitRange(ctx, proof, sequence)
}

type scopedPostCommitRangeAdmissionEngine struct{ *scopedAdmissionEngine }

func (s *scopedPostCommitRangeAdmissionEngine) BeginPostCommitSync(ctx context.Context) (context.Context, func()) {
	return s.base.(PostCommitRangeSyncer).BeginPostCommitSync(ctx)
}

func (s *scopedPostCommitRangeAdmissionEngine) ConfirmPostCommitRange(ctx context.Context, proof PostCommitRangeProof, sequence uint64) (bool, error) {
	return s.base.(PostCommitRangeSyncer).ConfirmPostCommitRange(ctx, proof, sequence)
}

func (s *scopedEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	return s.base.View(ctx, func(tx ReadTx) error { return fn(scopedReadTx{tx: tx, prefix: s.prefix}) })
}
func (s *scopedEngine) Update(ctx context.Context, fn func(Tx) error) error {
	return s.base.Update(ctx, func(tx Tx) error { return fn(scopedTx{scopedReadTx: scopedReadTx{tx: tx, prefix: s.prefix}, tx: tx}) })
}

// PrepareReplication captures a scoped namespace transaction without taking a
// second Authority barrier. Only an explicitly gate-aware base can provide the
// capability; callers must already hold that Authority's common write gate.
func (s *scopedEngine) PrepareReplication(ctx context.Context, fn func(Tx) error) ([]byte, error) {
	preparer, ok := s.base.(ReplicationPreparer)
	if !ok {
		return nil, errors.New("metadata base cannot prepare a replicated modification")
	}
	return preparer.PrepareReplication(ctx, func(tx Tx) error {
		return fn(scopedTx{scopedReadTx: scopedReadTx{tx: tx, prefix: s.prefix}, tx: tx})
	})
}
func (*scopedEngine) Close() error { return nil }

// DurableReplicatedCommit is captured when the scope is built. Scope is a
// bucket-prefixing delegation of the same transaction, so it can forward the
// capability only from a base that explicitly advertised it; unknown wrappers
// stay false and retain the caller's metadata barrier.
func (s *scopedEngine) DurableReplicatedCommit() bool { return s.durableCommit }

// HasDurableSync reports whether Sync on engine reaches a native Syncer.
// scopedEngine exposes Sync for compatibility even when its base cannot sync,
// so a capability decision must inspect through that wrapper instead of relying
// on a bare Syncer assertion. Other wrappers that explicitly implement Syncer
// are trusted to honor its durability contract.
func HasDurableSync(engine Engine) bool {
	if scoped, ok := engine.(scopedView); ok {
		return HasDurableSync(scoped.scopedBase())
	}
	_, ok := engine.(Syncer)
	return ok
}

func (s *scopedEngine) Sync(ctx context.Context) error {
	if syncer, ok := s.base.(Syncer); ok {
		return syncer.Sync(ctx)
	}
	return s.base.View(ctx, func(ReadTx) error { return nil })
}
func (s *scopedEngine) Barrier(ctx context.Context) error {
	if barrier, ok := s.base.(Barrier); ok {
		return barrier.Barrier(ctx)
	}
	return s.base.View(ctx, func(ReadTx) error { return nil })
}

type scopedReadTx struct {
	tx     ReadTx
	prefix []byte
}

func (s scopedReadTx) bucket(bucket []byte) []byte {
	if len(s.prefix) == 0 {
		return bucket
	}
	return append(append(make([]byte, 0, len(s.prefix)+len(bucket)), s.prefix...), bucket...)
}
func (s scopedReadTx) Get(bucket, key []byte) ([]byte, error) {
	return s.tx.Get(s.bucket(bucket), key)
}
func (s scopedReadTx) ForEach(bucket, prefix []byte, fn func([]byte, []byte) error) error {
	return s.tx.ForEach(s.bucket(bucket), prefix, fn)
}
func (s scopedReadTx) Range(bucket, prefix, after []byte, fn func([]byte, []byte) (bool, error)) error {
	if ranged, ok := s.tx.(RangeReadTx); ok {
		return ranged.Range(s.bucket(bucket), prefix, after, fn)
	}
	stopped := false
	return s.ForEach(bucket, prefix, func(key, value []byte) error {
		if stopped || len(after) != 0 && bytes.Compare(key, after) <= 0 {
			return nil
		}
		more, err := fn(key, value)
		stopped = !more
		return err
	})
}

type scopedTx struct {
	scopedReadTx
	tx Tx
}

func (s scopedTx) Put(bucket, key, value []byte) error {
	return s.tx.Put(s.bucket(bucket), key, value)
}
func (s scopedTx) Delete(bucket, key []byte) error {
	return s.tx.Delete(s.bucket(bucket), key)
}

func canonicalNamespaceNames(names map[string]string) (map[string]string, error) {
	result := map[string]string{"": ""}
	ids := map[string]string{"": ""}
	for name, id := range names {
		var err error
		name, err = namespace.CanonicalName(name)
		if err != nil || !validNamespaceID(id) || name == "" && id != "" || name != "" && id == "" {
			return nil, errors.New("invalid namespace name or ID")
		}
		if old, ok := result[name]; ok && old != id {
			return nil, errors.New("namespace name has conflicting IDs")
		}
		if old, ok := ids[id]; ok && old != name {
			return nil, errors.New("namespace ID has multiple names")
		}
		result[name], ids[id] = id, name
	}
	if len(result) > 64 {
		return nil, errors.New("namespace catalog exceeds 64 namespaces including default")
	}
	return result, nil
}

func readNamespacesTx(tx ReadTx) (map[string]string, error) {
	data, err := tx.Get(namespaceCatalogBucket, namespaceCatalogKey)
	if errors.Is(err, ErrNotFound) {
		return map[string]string{"": ""}, nil
	}
	if err != nil {
		return nil, err
	}
	var catalog namespaceCatalog
	if err := json.Unmarshal(data, &catalog); err != nil || catalog.Version != 1 || catalog.Names == nil {
		return nil, errors.New("invalid or unsupported namespace catalog")
	}
	names, err := canonicalNamespaceNames(catalog.Names)
	if err != nil || len(names) != len(catalog.Names) {
		return nil, errors.New("invalid namespace catalog identities")
	}
	for name, id := range catalog.Names {
		if name == "root" || names[name] != id {
			return nil, errors.New("noncanonical namespace catalog")
		}
	}
	return names, nil
}

// ReadNamespaces returns the durable display-name to stable-ID catalog.
// Legacy databases without a catalog contain only the default namespace.
func ReadNamespaces(ctx context.Context, engine Engine) (map[string]string, error) {
	if engine == nil {
		return nil, errors.New("metadata engine required")
	}
	var names map[string]string
	err := engine.View(ctx, func(tx ReadTx) error {
		var err error
		names, err = readNamespacesTx(tx)
		return err
	})
	return names, err
}

// EnsureNamespaces atomically appends namespace identities through engine.
// Existing names/IDs cannot be rebound. Omitted existing entries are retained;
// callers must either serve all returned namespaces or reject missing config.
func EnsureNamespaces(ctx context.Context, engine Engine, requested map[string]string) error {
	if engine == nil {
		return errors.New("metadata engine required")
	}
	if _, scoped := engine.(scopedView); scoped {
		return errors.New("namespace catalog requires the unscoped metadata engine")
	}
	wanted, err := canonicalNamespaceNames(requested)
	if err != nil {
		return err
	}
	return engine.Update(ctx, func(tx Tx) error {
		existing, err := readNamespacesTx(tx)
		if err != nil {
			return err
		}
		ids := make(map[string]string, len(existing))
		for name, id := range existing {
			ids[id] = name
		}
		for name, id := range wanted {
			if old, ok := existing[name]; ok && old != id {
				return fmt.Errorf("namespace %q cannot change ID", name)
			}
			if old, ok := ids[id]; ok && old != name {
				return fmt.Errorf("namespace ID %q already belongs to %q", id, old)
			}
			existing[name], ids[id] = id, name
		}
		if len(existing) > 64 {
			return errors.New("namespace catalog exceeds 64 namespaces including default")
		}
		data, err := json.Marshal(namespaceCatalog{Version: 1, Names: existing})
		if err != nil {
			return err
		}
		return tx.Put(namespaceCatalogBucket, namespaceCatalogKey, data)
	})
}

// ReconcileNamespaces replaces display names from a trusted identity catalog.
// Every persisted stable ID must remain present; removing storage identities is
// never an implicit consequence of an account rename or configuration change.
// Static configuration should use EnsureNamespaces, which also fixes names.
func ReconcileNamespaces(ctx context.Context, engine Engine, requested map[string]string) error {
	if engine == nil {
		return errors.New("metadata engine required")
	}
	if _, scoped := engine.(scopedView); scoped {
		return errors.New("namespace catalog requires the unscoped metadata engine")
	}
	wanted, err := canonicalNamespaceNames(requested)
	if err != nil {
		return err
	}
	ids := make(map[string]bool, len(wanted))
	for _, id := range wanted {
		ids[id] = true
	}
	return engine.Update(ctx, func(tx Tx) error {
		existing, err := readNamespacesTx(tx)
		if err != nil {
			return err
		}
		for name, id := range existing {
			if !ids[id] {
				return fmt.Errorf("identity catalog omits persisted namespace %q", name)
			}
		}
		data, err := json.Marshal(namespaceCatalog{Version: 1, Names: wanted})
		if err != nil {
			return err
		}
		return tx.Put(namespaceCatalogBucket, namespaceCatalogKey, data)
	})
}

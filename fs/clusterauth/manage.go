package clusterauth

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/namespace"
	bolt "go.etcd.io/bbolt"
)

const maxCredentials = 8192
const RevocationPageSize = 1024

type namespaceRequest struct {
	ID string `json:"id"`
}
type keyRequest struct {
	AccessKeyID string `json:"access_key_id"`
}
type revocationRequest struct {
	Since uint64 `json:"since"`
}

func validateNamespace(p NamespacePolicy) error {
	name, err := namespace.CanonicalName(p.Name)
	if err != nil || name != p.Name || !namespace.ValidID(p.ID) || (p.ID == "") != (p.Name == "") {
		return cluster.Error(cluster.CodeInvalidArgument, "invalid namespace identity")
	}
	if p.QuotaBytes < 0 || p.CacheBytes < 0 || p.ReadCacheBytes < 0 || p.Workers < 0 || p.Workers > 4096 || p.Weight < 0 || p.Weight > 1000000 || p.MaxInflight < 0 || p.MaxInflight > 65536 {
		return cluster.Error(cluster.CodeInvalidArgument, "invalid namespace resource policy")
	}
	return nil
}

func (s *Server) mutate(ctx context.Context, build func(*stateSnapshot) (mutation, error)) error {
	if s.closed.Load() {
		return cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	if s.gate != nil {
		if err := s.gate(ctx); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mutationMu.Lock()
	defer s.mutationMu.Unlock()
	prepare := func(ctx context.Context, seq uint64) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var snapshot *stateSnapshot
		if err := s.db.View(func(tx *bolt.Tx) error { var err error; snapshot, err = readSnapshot(tx); return err }); err != nil {
			return nil, err
		}
		op, err := build(snapshot)
		if err != nil {
			return nil, err
		}
		op.Version = storeVersion
		return encodeRecord(op)
	}
	s.commitMu.RLock()
	commit := s.commit
	s.commitMu.RUnlock()
	if commit != nil {
		return commit(ctx, prepare)
	}
	seq, err := s.AppliedSequence(ctx)
	if err != nil {
		return err
	}
	payload, err := prepare(ctx, seq+1)
	if err != nil {
		return err
	}
	return s.Apply(ctx, seq+1, payload)
}

func (s *Server) Catalog(ctx context.Context) ([]NamespacePolicy, error) {
	if s.closed.Load() {
		return nil, cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	if s.gate != nil {
		if err := s.gate(ctx); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return sortedPolicies(s.snapshot.Load()), nil
}

func (s *Server) CreateNamespace(ctx context.Context, p NamespacePolicy) (NamespacePolicy, error) {
	name, err := namespace.CanonicalName(p.Name)
	if err != nil {
		return NamespacePolicy{}, err
	}
	if name == "" || p.ID != "" || p.Revision != 0 {
		return NamespacePolicy{}, cluster.Error(cluster.CodeInvalidArgument, "new named namespace requires an unassigned ID/revision")
	}
	p.Name = name
	p.ID, err = cluster.NewSecret()
	if err != nil {
		return NamespacePolicy{}, err
	}
	p.Revision = 1
	if err := validateNamespace(p); err != nil {
		return NamespacePolicy{}, err
	}
	err = s.mutate(ctx, func(snapshot *stateSnapshot) (mutation, error) {
		if len(snapshot.namespaces) >= 64 {
			return mutation{}, cluster.Error(cluster.CodeResourceExhausted, "namespace catalog is full")
		}
		for _, old := range snapshot.namespaces {
			if old.Name == p.Name || old.ID == p.ID {
				return mutation{}, cluster.Error(cluster.CodeAlreadyExists, "namespace exists")
			}
		}
		return mutation{Namespaces: []namespaceChange{{Record: namespaceRecord{storeVersion, p}}}}, nil
	})
	return p, err
}

func (s *Server) UpdateNamespace(ctx context.Context, p NamespacePolicy) (NamespacePolicy, error) {
	name, err := namespace.CanonicalName(p.Name)
	if err != nil {
		return NamespacePolicy{}, err
	}
	p.Name = name
	if err := validateNamespace(p); err != nil {
		return NamespacePolicy{}, err
	}
	err = s.mutate(ctx, func(snapshot *stateSnapshot) (mutation, error) {
		old, ok := snapshot.namespaces[p.ID]
		if !ok {
			return mutation{}, cluster.Error(cluster.CodeNotFound, "namespace not found")
		}
		if p.Revision != 0 && p.Revision != old.Revision {
			return mutation{}, cluster.Error(cluster.CodeConflict, "namespace revision changed")
		}
		for id, candidate := range snapshot.namespaces {
			if id != p.ID && candidate.Name == p.Name {
				return mutation{}, cluster.Error(cluster.CodeAlreadyExists, "namespace name exists")
			}
		}
		p.Revision = old.Revision + 1
		op := mutation{Namespaces: []namespaceChange{{Expected: old.Revision, Record: namespaceRecord{storeVersion, p}}}}
		if old.Disabled != p.Disabled {
			keys := make([]string, 0)
			for ak, r := range snapshot.credentials {
				if !r.Deleted && !r.Info.Retired && isUser(r.Info.Roles) && r.Info.NamespaceID == p.ID {
					keys = append(keys, ak)
				}
			}
			sort.Strings(keys)
			for _, ak := range keys {
				r := snapshot.credentials[ak]
				previous := r.Info.Revision
				r.Info.Revision++
				op.Credentials = append(op.Credentials, credentialChange{previous, r})
			}
		}
		return op, nil
	})
	return p, err
}

func (s *Server) DisableNamespace(ctx context.Context, id string) error {
	snapshot := s.snapshot.Load()
	p, ok := snapshot.namespaces[id]
	if !ok {
		return cluster.Error(cluster.CodeNotFound, "namespace not found")
	}
	p.Disabled = true
	_, err := s.UpdateNamespace(ctx, p)
	return err
}

func (s *Server) CreateKey(ctx context.Context, q KeyRequest) (CreatedCredential, error) {
	if !namespace.ValidID(q.NamespaceID) || len(q.Principal) > 256 || strings.TrimSpace(q.Principal) == "" || !q.Expires.IsZero() && !time.Now().Before(q.Expires) {
		return CreatedCredential{}, cluster.Error(cluster.CodeInvalidArgument, "valid key principal, namespace and future expiry required")
	}
	if len(q.Roles) == 0 {
		q.Roles = []string{"client"}
	}
	if len(q.Roles) != 1 || q.Roles[0] != "client" && q.Roles[0] != "reader" && q.Roles[0] != "admin" || q.Roles[0] == "admin" && q.NamespaceID != "" {
		return CreatedCredential{}, cluster.Error(cluster.CodeInvalidArgument, "new key role must be client/reader, or admin in the default control scope")
	}
	ak, err := cluster.NewSecret()
	if err != nil {
		return CreatedCredential{}, err
	}
	secret, err := cluster.NewSecret()
	if err != nil {
		return CreatedCredential{}, err
	}
	result := CreatedCredential{CredentialInfo: CredentialInfo{AccessKeyID: ak, Principal: q.Principal, NamespaceID: q.NamespaceID, Roles: append([]string(nil), q.Roles...), Expires: q.Expires, Revision: 1}, SecretAccessKey: secret}
	err = s.mutate(ctx, func(snapshot *stateSnapshot) (mutation, error) {
		p, ok := snapshot.namespaces[q.NamespaceID]
		if !ok || p.Disabled && q.Roles[0] != "admin" {
			return mutation{}, cluster.Error(cluster.CodePermissionDenied, "namespace unavailable")
		}
		if len(snapshot.credentials) >= maxCredentials {
			return mutation{}, cluster.Error(cluster.CodeResourceExhausted, "credential catalog is full")
		}
		if _, ok := snapshot.credentials[ak]; ok {
			return mutation{}, cluster.Error(cluster.CodeAlreadyExists, "credential already used")
		}
		return mutation{Credentials: []credentialChange{{Record: credentialRecord{Version: storeVersion, Info: result.CredentialInfo, Secret: secret}}}}, nil
	})
	if err != nil {
		return CreatedCredential{}, err
	}
	return result, nil
}

func (s *Server) ListKeys(ctx context.Context, namespaceID string) ([]CredentialInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snapshot := s.snapshot.Load()
	if _, ok := snapshot.namespaces[namespaceID]; !ok {
		return nil, cluster.Error(cluster.CodeNotFound, "namespace not found")
	}
	keys := make([]CredentialInfo, 0)
	for _, r := range snapshot.credentials {
		if !r.Deleted && r.Info.NamespaceID == namespaceID {
			info := r.Info
			info.Roles = append([]string(nil), info.Roles...)
			keys = append(keys, info)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].AccessKeyID < keys[j].AccessKeyID })
	return keys, nil
}

func (s *Server) changeKey(ctx context.Context, ak string, remove bool) error {
	return s.mutate(ctx, func(snapshot *stateSnapshot) (mutation, error) {
		r, ok := snapshot.credentials[ak]
		if !ok || r.Deleted {
			return mutation{}, cluster.Error(cluster.CodeNotFound, "credential not found")
		}
		previous := r.Info.Revision
		r.Info.Revision++
		r.Info.Disabled = true
		r.Deleted = remove
		if remove {
			r.Secret = ""
		}
		return mutation{Credentials: []credentialChange{{previous, r}}}, nil
	})
}
func (s *Server) DisableKey(ctx context.Context, ak string) error { return s.changeKey(ctx, ak, false) }
func (s *Server) DeleteKey(ctx context.Context, ak string) error  { return s.changeKey(ctx, ak, true) }

func (s *Server) RotateKey(ctx context.Context, ak string) (CreatedCredential, error) {
	newAK, err := cluster.NewSecret()
	if err != nil {
		return CreatedCredential{}, err
	}
	secret, err := cluster.NewSecret()
	if err != nil {
		return CreatedCredential{}, err
	}
	var result CreatedCredential
	err = s.mutate(ctx, func(snapshot *stateSnapshot) (mutation, error) {
		old, ok := snapshot.credentials[ak]
		if !ok || old.Deleted {
			return mutation{}, cluster.Error(cluster.CodeNotFound, "credential not found")
		}
		if !credentialActive(snapshot.namespaces, old, time.Now()) {
			return mutation{}, cluster.Error(cluster.CodePermissionDenied, "cannot rotate inactive credential")
		}
		if len(snapshot.credentials) >= maxCredentials {
			return mutation{}, cluster.Error(cluster.CodeResourceExhausted, "credential catalog is full")
		}
		if _, ok := snapshot.credentials[newAK]; ok {
			return mutation{}, errors.New("new credential already used")
		}
		previous := old.Info.Revision
		old.Info.Revision++
		old.Info.Disabled = true
		info := old.Info
		info.AccessKeyID = newAK
		info.Disabled = false
		info.Revision = 1
		info.Roles = append([]string(nil), info.Roles...)
		result = CreatedCredential{info, secret}
		return mutation{Credentials: []credentialChange{{previous, old}, {Record: credentialRecord{Version: storeVersion, Info: info, Secret: secret}}}}, nil
	})
	if err != nil {
		return CreatedCredential{}, err
	}
	return result, nil
}

// Revocations returns one bounded page. Continue from the last Sequence until
// an empty page; the feed includes tombstones and namespace transitions.
func (s *Server) Revocations(ctx context.Context, since uint64) ([]Revocation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := make([]Revocation, 0)
	err := s.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(revocationBucket).Cursor()
		if since == ^uint64(0) {
			return nil
		}
		for k, v := cursor.Seek(sequenceKey(since + 1)); k != nil && len(result) < RevocationPageSize; k, v = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			var r Revocation
			if err := decodeRecord(v, &r); err != nil {
				return err
			}
			result = append(result, r)
		}
		return nil
	})
	return result, err
}

func (s *Server) manage(ctx context.Context, method string, raw json.RawMessage) (any, error) {
	switch method {
	case "catalog.list":
		return s.Catalog(ctx)
	case "namespace.create", "namespace.update":
		var p NamespacePolicy
		if err := decodeRequest(raw, &p); err != nil {
			return nil, err
		}
		if method == "namespace.create" {
			return s.CreateNamespace(ctx, p)
		}
		return s.UpdateNamespace(ctx, p)
	case "namespace.disable":
		var q namespaceRequest
		if err := decodeRequest(raw, &q); err != nil {
			return nil, err
		}
		return struct{}{}, s.DisableNamespace(ctx, q.ID)
	case "key.create":
		var q KeyRequest
		if err := decodeRequest(raw, &q); err != nil {
			return nil, err
		}
		return s.CreateKey(ctx, q)
	case "key.list":
		var q namespaceRequest
		if err := decodeRequest(raw, &q); err != nil {
			return nil, err
		}
		return s.ListKeys(ctx, q.ID)
	case "key.disable", "key.delete", "key.rotate":
		var q keyRequest
		if err := decodeRequest(raw, &q); err != nil {
			return nil, err
		}
		if method == "key.rotate" {
			return s.RotateKey(ctx, q.AccessKeyID)
		}
		if method == "key.delete" {
			return struct{}{}, s.DeleteKey(ctx, q.AccessKeyID)
		}
		return struct{}{}, s.DisableKey(ctx, q.AccessKeyID)
	case "revocation.list":
		var q revocationRequest
		if err := decodeRequest(raw, &q); err != nil {
			return nil, err
		}
		return s.Revocations(ctx, q.Since)
	default:
		return nil, cluster.Error(cluster.CodeNotFound, "unknown Auth management method")
	}
}

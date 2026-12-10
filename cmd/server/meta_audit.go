package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

const metaAuditVersion = 1

// metaAuditEvent deliberately carries only a request digest, never the raw
// payload. Admin membership-certificate requests contain private key material.
type metaAuditEvent struct {
	Version       int      `json:"version"`
	Time          string   `json:"time"`
	Node          string   `json:"node"`
	Principal     string   `json:"principal"`
	Roles         []string `json:"roles"`
	Method        string   `json:"method"`
	Phase         string   `json:"phase"`
	RequestSHA256 string   `json:"request_sha256"`
	Outcome       string   `json:"outcome"`
	Code          string   `json:"code,omitempty"`
	DurationMS    int64    `json:"duration_ms,omitempty"`
}

// metaAuditLogger is an append-only, single-writer JSONL audit sink. Each
// record is synced before the audited mutation is allowed to run and again
// before its result is returned to the caller.
type metaAuditLogger struct {
	mu   sync.Mutex
	file *os.File
	node string
	now  func() time.Time
}

func openMetaAuditLogger(path, node string) (*metaAuditLogger, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("audit log path is required")
	}
	file, err := openMetaAuditFile(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, errors.New("audit log must be a regular file")
	}
	return &metaAuditLogger{file: file, node: node, now: time.Now}, nil
}

func (l *metaAuditLogger) append(event metaAuditEvent) error {
	if l == nil || l.file == nil {
		return errors.New("audit logger is closed")
	}
	event.Version = metaAuditVersion
	event.Time = l.now().UTC().Format(time.RFC3339Nano)
	event.Node = l.node
	sort.Strings(event.Roles)
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return errors.New("audit logger is closed")
	}
	if _, err := l.file.Write(raw); err != nil {
		return err
	}
	return l.file.Sync()
}

func (l *metaAuditLogger) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}

func metaAuditMethod(method string) bool {
	switch method {
	case "authority.membership.plan", "authority.membership.certificate",
		"authority.membership.approve",
		"authority.membership.add", "authority.membership.remove", "authority.membership.transfer",
		cm.MethodMigrationFence, cm.MethodMigrationFenceBegin, cm.MethodMigrationClear,
		cm.MethodDeletionFenceEnd, cm.MethodMigrationOperationBegin, cm.MethodMigrationOperationEnd,
		cm.MethodMigrationOperationProof, cm.MethodMigrationCaptureSource, cm.MethodMigrationCaptureInit,
		cm.MethodMigrationCaptureInitEffects, cm.MethodMigrationCaptureMember,
		cm.MethodMigrationCaptureInitTransition, cm.MethodMigrationCaptureMemberInitTransition,
		cm.MethodHashiCorpTargetStop, cm.MethodServingDrainBegin, cm.MethodServingDrainBeginUnderMigration,
		cm.MethodServingDrainEnd, cm.MethodServingDrainEndUnderMigration, methodServingDrainForward, cm.MethodSnapshotCreate,
		cm.MethodRaftWALCompaction, "authority.maintenance", "backup.create", "backup.namespace.create":
		return true
	}
	return strings.HasPrefix(method, "writerlease.")
}

// newMetaAuditHandler writes a durable intent record before invoking a
// high-risk admin handler and a result record after it returns. A failed
// intent write rejects the operation before it can mutate state. A failed
// result write is reported as unavailable because the mutation may already
// have applied; callers must reconcile by status instead of blindly retrying.
func newMetaAuditHandler(logger *metaAuditLogger, next cluster.RPCHandler) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if logger == nil || !metaAuditMethod(method) {
			return next(ctx, principal, method, raw)
		}
		digest := sha256.Sum256(raw)
		requestSHA := hex.EncodeToString(digest[:])
		roles := append([]string(nil), principal.Roles...)
		base := metaAuditEvent{Principal: principal.ID, Roles: roles, Method: method, RequestSHA256: requestSHA, Phase: "begin", Outcome: "allowed"}
		if err := logger.append(base); err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "audit log intent append failed before operation: "+err.Error())
		}
		started := time.Now()
		result, callErr := next(ctx, principal, method, raw)
		end := base
		end.Phase = "end"
		end.DurationMS = time.Since(started).Milliseconds()
		if callErr == nil {
			end.Outcome = "ok"
		} else {
			end.Outcome = "error"
			end.Code = "internal"
			var rpcErr *cluster.RPCError
			if errors.As(callErr, &rpcErr) && rpcErr.Code != "" {
				end.Code = rpcErr.Code
			}
		}
		if err := logger.append(end); err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "audit log result append failed; operation outcome is not proven")
		}
		return result, callErr
	}
}

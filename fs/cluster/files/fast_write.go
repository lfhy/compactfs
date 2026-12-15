package files

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
)

const fastLocalWriteOperation = "file.write.fast"

// serveFastWrite is the local-export single-shot write lane. The static
// identity MAC covers the handle, session, offset, body length/hash and
// request ID; the server still checks live session/handle ownership, lease
// fences, quiesce admission and the complete body before entering the core.
// It deliberately has no reusable plan or Authority STS grant, so one 1 MiB
// FUSE write costs one authenticated HTTP round trip instead of a control
// write.plan round trip followed by a second HTTP request.
func (s *Server) serveFastWrite(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.FastLocalWrite || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	identity, scope, err := cluster.VerifyIdentityRequest(r, s.cfg.NodeID, fastLocalWriteOperation, s.cfg.Keys)
	if err != nil {
		http.Error(w, "invalid credentials", http.StatusForbidden)
		return
	}
	if !hasStaticClientRole(identity.Roles) || identity.NamespaceID != s.cfg.NamespaceID {
		http.Error(w, "write permission denied", http.StatusForbidden)
		return
	}
	p := cluster.Principal{ID: identity.Principal, AccessKeyID: r.Header.Get(cluster.HeaderAccessKey), NamespaceID: identity.NamespaceID, Revision: identity.Revision, Roles: append([]string(nil), identity.Roles...)}
	if s.cfg.RequestAdmission != nil {
		if err := s.cfg.RequestAdmission(r.Context(), p, "http.fast-write"); err != nil {
			http.Error(w, "serving admission unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	if s.cfg.BeginPrincipal != nil {
		release, err := s.cfg.BeginPrincipal(r.Context(), p)
		if err != nil {
			http.Error(w, "credential revoked", http.StatusForbidden)
			return
		}
		defer release()
	}
	if s.cfg.AuthorizePrincipal != nil {
		if err := s.cfg.AuthorizePrincipal(r.Context(), p); err != nil {
			http.Error(w, "credential revoked", http.StatusForbidden)
			return
		}
	}
	if s.cfg.Admission != nil {
		release, err := s.cfg.Admission.Acquire(r.Context(), identity.NamespaceID)
		if err != nil {
			http.Error(w, "namespace admission unavailable", http.StatusTooManyRequests)
			return
		}
		defer release()
	}
	if s.cfg.Gate != nil {
		if err := s.cfg.Gate(r.Context()); err != nil {
			http.Error(w, "authority unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	if r.ContentLength < 0 || r.ContentLength != scope.Object.Size || scope.Object.Size > int64(s.cfg.MaxIO) {
		http.Error(w, "length mismatch", http.StatusBadRequest)
		return
	}
	deadline := time.Now().Add(s.cfg.PlanTTL)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	*r = *r.WithContext(ctx)

	// Validate the handle/session before reading an attacker-controlled body.
	// The epoch is captured so a close or lease transition during the body wait
	// cannot turn an old request into a new write.
	if err := lockContext(r.Context(), &s.mu); err != nil {
		return
	}
	if s.closed || s.quiescing || s.recoveryRequired {
		s.mu.Unlock()
		http.Error(w, "volume unavailable", http.StatusServiceUnavailable)
		return
	}
	session, ok := s.sessions[scope.Session]
	h, handleOK := s.handles[scope.Handle]
	if !ok || session.principal != identity.Principal || session.closing || !handleOK || h.principal != identity.Principal || h.session != scope.Session || s.liveLease(h.file) {
		s.mu.Unlock()
		http.Error(w, "stale file handle", http.StatusGone)
		return
	}
	f := h.file
	epoch := f.writeEpoch
	if len(s.plans)+int(s.pendingPlans.Load()) >= s.cfg.MaxPlans {
		s.mu.Unlock()
		http.Error(w, "write capacity unavailable", http.StatusTooManyRequests)
		return
	}
	replayKey := scope.Session + "\x00" + scope.RequestID
	if _, duplicate := s.fastRequests[replayKey]; duplicate {
		s.mu.Unlock()
		http.Error(w, "duplicate request", http.StatusConflict)
		return
	}
	for len(s.fastRequests) >= s.cfg.MaxPlans {
		if len(s.fastRequestFIFO) == 0 {
			s.mu.Unlock()
			http.Error(w, "write replay capacity unavailable", http.StatusTooManyRequests)
			return
		}
		old := s.fastRequestFIFO[0]
		s.fastRequestFIFO = s.fastRequestFIFO[1:]
		if _, present := s.fastRequests[old]; present {
			delete(s.fastRequests, old)
			continue
		}
	}
	s.fastRequests[replayKey] = struct{}{}
	s.fastRequestFIFO = append(s.fastRequestFIFO, replayKey)
	retainReplay := false
	defer func() {
		if retainReplay {
			return
		}
		s.mu.Lock()
		delete(s.fastRequests, replayKey)
		s.fastRequestFIFO = removeFastRequestKey(s.fastRequestFIFO, replayKey)
		s.mu.Unlock()
	}()
	s.pendingPlans.Add(1)
	pending := true
	defer func() {
		if pending {
			s.pendingPlans.Add(-1)
		}
	}()
	s.touchSession(scope.Session, identity.Principal)
	s.mu.Unlock()

	body, err := s.readFastWriteBody(r)
	if err != nil || int64(len(body)) != scope.Object.Size || chunk.Hash(body) != scope.Object.Hash {
		s.writeBodyPool.release(body)
		http.Error(w, "integrity check failed", http.StatusBadRequest)
		return
	}
	if err := r.Context().Err(); err != nil {
		s.writeBodyPool.release(body)
		return
	}

	if err := lockContext(r.Context(), &s.mu); err != nil {
		s.writeBodyPool.release(body)
		return
	}
	currentSession, sessionOK := s.sessions[scope.Session]
	if s.closed || s.quiescing || s.recoveryRequired || !sessionOK || currentSession.epoch != session.epoch || !s.transferSessionLive(scope.Session) {
		s.mu.Unlock()
		s.writeBodyPool.release(body)
		http.Error(w, "stale file handle", http.StatusGone)
		return
	}
	current, handleOK := s.handles[scope.Handle]
	if !handleOK || current.file != f || current.principal != identity.Principal || current.session != scope.Session || s.liveLease(f) || f.writeEpoch != epoch {
		s.mu.Unlock()
		s.writeBodyPool.release(body)
		http.Error(w, "write fence changed", http.StatusGone)
		return
	}
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		s.writeBodyPool.release(body)
		http.Error(w, "volume quiescing; retry the write", http.StatusServiceUnavailable)
		return
	}
	lockErr := lockRContext(r.Context(), &f.mu)
	if lockErr != nil {
		s.mu.Unlock()
		s.writeBodyPool.release(body)
		return
	}
	s.mu.Unlock()
	n, writeErr := f.file.WriteAt(r.Context(), body, scope.Offset)
	f.mu.RUnlock()
	s.endMutation()
	defer s.writeBodyPool.release(body)

	result := failure(writeErr)
	result.N = n
	retainReplay = true
	pending = false
	s.pendingPlans.Add(-1)
	s.writeFastAck(w, r, identity.SecretAccessKey, scope.Object.ID, result)
}

func (s *Server) readFastWriteBody(r *http.Request) ([]byte, error) {
	if s.writeBodyPool == nil {
		return readExact(r.Body, r.ContentLength)
	}
	body, err := s.writeBodyPool.acquire(r.ContentLength)
	if err != nil {
		return nil, err
	}
	if err := readExactInto(r.Body, body); err != nil {
		s.writeBodyPool.release(body)
		return nil, err
	}
	return body, nil
}

func (s *Server) writeFastAck(w http.ResponseWriter, r *http.Request, secret, objectID string, result reply) {
	data, _ := json.Marshal(result)
	payload := []byte(objectID + "\n" + r.Header.Get(cluster.HeaderRequestID) + "\n" + string(data))
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Compactfs-Ack", cluster.SignReceipt(secret, payload))
	_, _ = w.Write(data)
}

func hasStaticClientRole(roles []string) bool {
	for _, role := range roles {
		if role == "client" {
			return true
		}
	}
	return false
}

func removeFastRequestKey(queue []string, key string) []string {
	for i, candidate := range queue {
		if candidate == key {
			copy(queue[i:], queue[i+1:])
			return queue[:len(queue)-1]
		}
	}
	return queue
}

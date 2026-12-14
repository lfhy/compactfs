package files

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

// A compatibility file transfer owns user admission through the HTTP flush.
// Its trusted ticket and server lifetime bound every admission/lock/body wait.
func (s *Server) serveTransfer(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	claims, err := s.cfg.Authority.VerifyCredentialsForRequest(r, s.cfg.NodeID)
	if err != nil {
		http.Error(w, "invalid credentials", http.StatusForbidden)
		return
	}
	p := cluster.Principal{ID: claims.Principal, AccessKeyID: claims.Grant.OriginAccessKeyID, NamespaceID: claims.Grant.NamespaceID, Revision: claims.Grant.CredentialRevision, Roles: []string{"client"}}
	if s.cfg.RequestAdmission != nil {
		if err := s.cfg.RequestAdmission(r.Context(), p, "http.transfer"); err != nil {
			http.Error(w, "serving admission unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	target := s.namespace(claims.Grant.NamespaceID)
	if target == nil {
		http.Error(w, "namespace unavailable", http.StatusForbidden)
		return
	}
	deadline := started.Add(s.cfg.PlanTTL)
	if target.cfg.PlanTTL > 0 {
		deadline = minTime(deadline, started.Add(target.cfg.PlanTTL))
	}
	deadline = minTime(deadline, claims.Grant.Expires)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	stopServer := context.AfterFunc(s.ctx, cancel)
	stopTarget := func() bool { return true }
	if target != s {
		stopTarget = context.AfterFunc(target.ctx, cancel)
	}
	if s.ctx.Err() != nil || target.ctx.Err() != nil {
		cancel()
	}
	finishIO := boundFileTransferIO(ctx, w)
	defer func() {
		stopServer()
		stopTarget()
		finishIO()
		cancel()
	}()
	// Keep the request pointer stable: VerifyCredentialsForRequest bound its
	// derived secret to this exact request before the deadline context was
	// installed. The assignment preserves that context while changing only the
	// request's cancellation/deadline view.
	*r = *r.WithContext(ctx)
	// Expired admission or lock waits must not become an implicit HTTP 200
	// once cleanup clears the expired keepalive connection deadlines.
	defer func() {
		if ctx.Err() != nil {
			panic(http.ErrAbortHandler)
		}
	}()
	if s.cfg.AuthorizePrincipal != nil {
		if s.cfg.BeginPrincipal != nil {
			release, err := s.cfg.BeginPrincipal(ctx, p)
			if err != nil {
				http.Error(w, "credential revoked", http.StatusForbidden)
				return
			}
			defer release()
		}
		if err := s.cfg.AuthorizePrincipal(ctx, p); err != nil {
			http.Error(w, "credential revoked", http.StatusForbidden)
			return
		}
	}
	if target.cfg.Admission != nil {
		release, err := target.cfg.Admission.Acquire(ctx, claims.Grant.NamespaceID)
		if err != nil {
			http.Error(w, "namespace admission unavailable", http.StatusTooManyRequests)
			return
		}
		defer release()
	}
	target.transfer(w, r)
	if err := ctx.Err(); err != nil {
		panic(http.ErrAbortHandler)
	}
	if err := http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		panic(http.ErrAbortHandler)
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// Cancellation must interrupt blocked socket I/O, then join the callback
// before restoring deadlines for a subsequent request on the same connection.
func boundFileTransferIO(ctx context.Context, w http.ResponseWriter) func() {
	control := http.NewResponseController(w)
	if deadline, ok := ctx.Deadline(); ok {
		_ = control.SetReadDeadline(deadline)
		_ = control.SetWriteDeadline(deadline)
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = control.SetReadDeadline(time.Now())
		_ = control.SetWriteDeadline(time.Now())
	})
	return func() {
		if !stop() {
			<-done
		}
		_ = control.SetReadDeadline(time.Time{})
		_ = control.SetWriteDeadline(time.Time{})
	}
}

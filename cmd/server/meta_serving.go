package server

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/lfhy/compactfs/fs/cluster"
)

// metaServingControlBypass keeps only authenticated consensus, migration
// administration and Data registration reachable while first-start serving is
// held. Their original handlers still perform their own identity/role checks.
func metaServingControlBypass(method string) bool {
	return isMigrationAdminMethod(method) || method == "authority.raft" || method == "node.register" || method == "node.heartbeat"
}

func metaServingControl(check func(context.Context) error, next cluster.RPCHandler) cluster.RPCHandler {
	admit := metaServingRequest(check)
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if err := admit(ctx, p, method); err != nil {
			return nil, err
		}
		return next(ctx, p, method, raw)
	}
}

// The Files hook runs before account refresh and namespace creation, including
// metadata long polls and maintenance handlers that run before the Files Gate.
func metaServingRequest(check func(context.Context) error) func(context.Context, cluster.Principal, string) error {
	return func(ctx context.Context, _ cluster.Principal, method string) error {
		if check != nil && !metaServingControlBypass(method) {
			if err := check(ctx); err != nil {
				return cluster.Error(cluster.CodeUnavailable, "Meta first-start serving authorization unavailable")
			}
		}
		return nil
	}
}

// metaServingAdmission adds the operator's migration authorization before the
// existing fresh-quorum/generation gate. It never substitutes for that gate.
func metaServingAdmission(check, admit func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		if check != nil {
			if err := check(ctx); err != nil {
				return err
			}
		}
		return admit(ctx)
	}
}

// metaServingNodes covers both Data and compute routes. The forwarders retain
// their original ticket and, for Data, quorum checks after this policy check.
func metaServingNodes(check func(context.Context) error, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := check(r.Context()); err != nil {
			http.Error(w, "Meta first-start serving authorization unavailable", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}

package auth

import (
	"context"
	"net/http"
)

// Only the authenticated migration handler installs this process-private
// context value around its native quiesce. Wire requests cannot set it. That
// control path still calls the original Authority gate, including its exact
// migration-fenced sentinel and fresh quorum checks in the owning handler.
type authMigrationServingContextKey struct{}

// authServingAdmission checks the operator's fixed-target migration
// authorization first and then performs the original fresh quorum admission.
// Bootstrap and authenticated replication/admin dispatch keep their existing
// control paths; migration quiesce retains original Authority admission.
func authServingAdmission(check, admit func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		if bypass, _ := ctx.Value(authMigrationServingContextKey{}).(bool); !bypass {
			if err := check(ctx); err != nil {
				return err
			}
		}
		return admit(ctx)
	}
}

func authServingHealth(admit func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := admit(r.Context()); err != nil {
			http.Error(w, "Auth quorum leader or serving authorization unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

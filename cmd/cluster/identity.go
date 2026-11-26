package clusterruntime

import (
	"encoding/json"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
)

// MarshalConfig validates a complete service identity before serializing it.
func MarshalConfig(cfg cluster.Config) ([]byte, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return json.MarshalIndent(cfg, "", "  ")
}

// IdentityHasRole matches an explicitly granted identity role.
func IdentityHasRole(identity cluster.Identity, role string) bool {
	for _, value := range identity.Roles {
		if value == role {
			return true
		}
	}
	return false
}

// ControlEndpoint resolves the authenticated Meta control path.
func ControlEndpoint(base string) (string, error) {
	base, err := conf.NormalizeBaseURL(base, false)
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(base, "/v1/control") {
		base += "/v1/control"
	}
	return base, nil
}

// AuthControlEndpoint resolves the dedicated Auth control path. A caller may
// provide either a service base, a gateway base, or the Meta control path; the
// result always addresses Auth's authenticated RPC endpoint.
func AuthControlEndpoint(base string) (string, error) {
	base, err := conf.NormalizeBaseURL(base, false)
	if err != nil {
		return "", err
	}
	if strings.HasSuffix(base, "/v1/auth/control") {
		return base, nil
	}
	base = strings.TrimSuffix(base, "/v1/control")
	return base + "/v1/auth/control", nil
}

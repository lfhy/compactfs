// Package namespace defines the shared names and opaque IDs used by identity
// catalogs and storage scopes. It owns no accounts, persistence, or transport.
package namespace

import (
	"errors"
	"strings"
)

// CanonicalName maps the optional root alias to the default namespace.
// Display names are separate from immutable opaque IDs and never become paths.
func CanonicalName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || name == "root" {
		return "", nil
	}
	if len(name) > 64 || name[0] == '.' || name[0] == '-' || name[0] == '_' {
		return "", errors.New("invalid namespace name")
	}
	for _, ch := range name {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_' || ch == '.') {
			return "", errors.New("invalid namespace name")
		}
	}
	return name, nil
}

// ValidID accepts a bounded opaque identifier, or the default empty ID.
func ValidID(id string) bool {
	if len(id) > 128 {
		return false
	}
	for _, ch := range id {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_') {
			return false
		}
	}
	return true
}

package raft

import (
	"errors"
	"fmt"
	"sort"
)

// CapabilityVersion identifies the wire representation of the weighted Raft
// capability list. It is separate from the Raft request/response protocol
// version so an older peer can be rejected without changing append semantics.
const CapabilityVersion uint32 = 1

const CapabilityProbeOperation = "capability_probe"

var (
	// ErrCapabilityMismatch reports that at least one configured voter did not
	// advertise the exact capability set required by the caller.
	ErrCapabilityMismatch = errors.New("weighted raft capability mismatch")
)

// Capability is one versioned engine or command capability. Name is an
// opaque, stable identifier owned by the caller (for example an engine or a
// migration command); Version is the exact implementation version required by
// the caller. Capabilities are compared as a sorted set.
type Capability struct {
	Name    string `json:"name"`
	Version uint32 `json:"version"`
}

func cloneCapabilities(capabilities []Capability) []Capability {
	return append([]Capability(nil), capabilities...)
}

func normalizeCapabilities(capabilities []Capability) ([]Capability, error) {
	if capabilities == nil {
		return nil, nil
	}
	result := cloneCapabilities(capabilities)
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	for i, capability := range result {
		if capability.Name == "" {
			return nil, fmt.Errorf("%w: capability name is empty", ErrCapabilityMismatch)
		}
		if capability.Version == 0 {
			return nil, fmt.Errorf("%w: capability %q has zero version", ErrCapabilityMismatch, capability.Name)
		}
		if i > 0 && result[i-1].Name == capability.Name {
			return nil, fmt.Errorf("%w: duplicate capability %q", ErrCapabilityMismatch, capability.Name)
		}
	}
	return result, nil
}

func capabilitiesEqual(a, b []Capability) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Inputs have already been normalized, including duplicate/name/version checks.
func capabilitiesInclude(advertised, required []Capability) bool {
	i := 0
	for _, capability := range required {
		for i < len(advertised) && advertised[i].Name < capability.Name {
			i++
		}
		if i == len(advertised) || advertised[i] != capability {
			return false
		}
		i++
	}
	return true
}

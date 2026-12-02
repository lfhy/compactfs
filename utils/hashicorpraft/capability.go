package hashicorpraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"time"

	"github.com/hashicorp/raft"
)

const (
	CapabilityVersion       uint32 = 1
	capabilityFrameFormat          = "compactfs-hashicorp-raft-capability"
	capabilityFrameMagic           = "CPFS-CAP1"
	capabilityFrameMarker          = byte(0xc7)
	maxCapabilityFrameBytes        = 4096
)

// Capability is an immutable engine or command contract advertised by a
// HashiCorp voter. Names are owned by the adapter caller and versions are
// exact; a capability barrier compares the complete sorted set.
type Capability struct {
	Name    string `json:"name"`
	Version uint32 `json:"version"`
}

var ErrCapabilityMismatch = errors.New("hashicorpraft: capability mismatch")

type capabilityProbeResult struct {
	id       string
	response capabilityProbeResponse
	err      error
}

type capabilityProbeResponse struct {
	Format       string       `json:"format"`
	Version      uint32       `json:"version"`
	NodeID       string       `json:"node_id"`
	Capabilities []Capability `json:"capabilities"`
}

func cloneCapabilities(in []Capability) []Capability { return append([]Capability(nil), in...) }

func normalizeCapabilities(in []Capability) ([]Capability, error) {
	if in == nil {
		return nil, nil
	}
	out := cloneCapabilities(in)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	for i, capability := range out {
		if capability.Name == "" || capability.Version == 0 {
			return nil, fmt.Errorf("%w: invalid capability", ErrCapabilityMismatch)
		}
		if i > 0 && out[i-1].Name == capability.Name {
			return nil, fmt.Errorf("%w: duplicate capability %q", ErrCapabilityMismatch, capability.Name)
		}
	}
	return out, nil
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

// AllVoterCapabilityBarrier probes every configured static voter over the
// authenticated transport and waits for all results. It is deliberately
// separate from VerifyLeader/ReadBarrier: upstream quorum success does not
// prove that every voter runs the migration-fence command contract.
func (n *Node) AllVoterCapabilityBarrier(ctx context.Context, expectedTerm uint64, wanted []Capability) error {
	return n.allVoterCapabilityBarrier(ctx, expectedTerm, wanted, false)
}

// AllVoterRequiredCapabilitiesBarrier retains the authenticated all-static-voter
// checks while allowing additional advertisements. Each required name/version
// remains exact, and the original full-set API retains its equality contract.
func (n *Node) AllVoterRequiredCapabilitiesBarrier(ctx context.Context, expectedTerm uint64, required []Capability) error {
	return n.allVoterCapabilityBarrier(ctx, expectedTerm, required, true)
}

func (n *Node) allVoterCapabilityBarrier(ctx context.Context, expectedTerm uint64, wanted []Capability, requiredSubset bool) error {
	if expectedTerm == 0 {
		return ErrNotLeader
	}
	wanted, err := normalizeCapabilities(wanted)
	if err != nil || wanted == nil {
		if err != nil {
			return err
		}
		return ErrCapabilityMismatch
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := n.running(); err != nil {
		return err
	}
	status := n.Status()
	if status.State != "Leader" || status.Term != expectedTerm {
		return ErrNotLeader
	}
	n.mu.Lock()
	secure := n.secure
	localID := n.opts.NodeID
	members := append([]Member(nil), n.opts.Members...)
	localCapabilities := cloneCapabilities(n.opts.Capabilities)
	lifecycle := n.lifecycle
	timeout := n.opts.Timeout
	n.mu.Unlock()
	if secure == nil {
		return fmt.Errorf("%w: authenticated transport is required", ErrCapabilityMismatch)
	}
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	results := make(chan capabilityProbeResult, len(members))
	responses := make(map[string]capabilityProbeResult, len(members))
	responses[localID] = capabilityProbeResult{id: localID, response: capabilityProbeResponse{
		Format: capabilityFrameFormat, Version: CapabilityVersion,
		NodeID: localID, Capabilities: localCapabilities,
	}}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	stopLife := context.AfterFunc(lifecycle, cancel)
	pending := 0
	for _, member := range members {
		if member.ID == localID {
			continue
		}
		target := member
		pending++
		go func() {
			response, callErr := secure.capabilityProbe(probeCtx, target.Address)
			results <- capabilityProbeResult{id: target.ID, response: response, err: callErr}
		}()
	}
	for pending > 0 {
		result := <-results
		pending--
		responses[result.id] = result
	}
	cancel()
	stopLife()

	now := n.Status()
	if now.State != "Leader" || now.Term != expectedTerm {
		return ErrNotLeader
	}
	for _, member := range members {
		result, ok := responses[member.ID]
		if !ok || result.err != nil {
			return ErrCapabilityMismatch
		}
		if result.response.NodeID != member.ID || result.response.Version != CapabilityVersion ||
			result.response.Format != capabilityFrameFormat {
			return ErrCapabilityMismatch
		}
		advertised, normalizeErr := normalizeCapabilities(result.response.Capabilities)
		if normalizeErr != nil || (!requiredSubset && !capabilitiesEqual(advertised, wanted)) ||
			(requiredSubset && !capabilitiesInclude(advertised, wanted)) {
			return ErrCapabilityMismatch
		}
	}
	return nil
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

func encodeCapabilityPayload(payload any, marker bool) ([]byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxCapabilityFrameBytes {
		return nil, fmt.Errorf("%w: frame is %d bytes", ErrCapabilityMismatch, len(raw))
	}
	prefix := len(capabilityFrameMagic) + 4
	if marker {
		prefix++
	}
	frame := make([]byte, prefix+len(raw))
	offset := 0
	if marker {
		frame[0] = capabilityFrameMarker
		offset++
	}
	copy(frame[offset:], capabilityFrameMagic)
	offset += len(capabilityFrameMagic)
	binary.BigEndian.PutUint32(frame[offset:], uint32(len(raw)))
	offset += 4
	copy(frame[offset:], raw)
	return frame, nil
}

func readCapabilityPayload(r io.Reader) ([]byte, error) {
	header := make([]byte, len(capabilityFrameMagic)+4)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	if string(header[:len(capabilityFrameMagic)]) != capabilityFrameMagic {
		return nil, fmt.Errorf("%w: invalid frame magic", ErrCapabilityMismatch)
	}
	length := binary.BigEndian.Uint32(header[len(capabilityFrameMagic):])
	if length == 0 || length > maxCapabilityFrameBytes {
		return nil, fmt.Errorf("%w: invalid frame length %d", ErrCapabilityMismatch, length)
	}
	raw := make([]byte, length)
	if _, err := io.ReadFull(r, raw); err != nil {
		return nil, err
	}
	return raw, nil
}

func decodeCapabilityResponse(raw []byte) (capabilityProbeResponse, error) {
	var response capabilityProbeResponse
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&response); err != nil {
		return response, fmt.Errorf("%w: decode response: %v", ErrCapabilityMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return response, fmt.Errorf("%w: trailing response data", ErrCapabilityMismatch)
	}
	canonical, err := json.Marshal(response)
	if err != nil || !bytes.Equal(canonical, raw) {
		return response, fmt.Errorf("%w: noncanonical response", ErrCapabilityMismatch)
	}
	if response.Format != capabilityFrameFormat || response.Version != CapabilityVersion || response.NodeID == "" {
		return response, fmt.Errorf("%w: unsupported response identity/version", ErrCapabilityMismatch)
	}
	capabilities, err := normalizeCapabilities(response.Capabilities)
	if err != nil {
		return response, err
	}
	response.Capabilities = capabilities
	return response, nil
}

func (s *secureStream) handleCapabilityProbe(conn net.Conn) error {
	raw, err := readCapabilityPayload(conn)
	if err != nil {
		return err
	}
	var request struct {
		Format  string `json:"format"`
		Version uint32 `json:"version"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return fmt.Errorf("%w: decode request: %v", ErrCapabilityMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) || request.Format != capabilityFrameFormat || request.Version != CapabilityVersion {
		return fmt.Errorf("%w: invalid request", ErrCapabilityMismatch)
	}
	canonical, err := json.Marshal(request)
	if err != nil || !bytes.Equal(canonical, raw) {
		return fmt.Errorf("%w: noncanonical request", ErrCapabilityMismatch)
	}
	response, err := encodeCapabilityPayload(capabilityProbeResponse{
		Format: capabilityFrameFormat, Version: CapabilityVersion,
		NodeID: s.localNodeID, Capabilities: cloneCapabilities(s.capabilities),
	}, false)
	if err != nil {
		return err
	}
	_, err = conn.Write(response)
	return err
}

func (s *secureStream) capabilityProbe(ctx context.Context, address string) (capabilityProbeResponse, error) {
	var zero capabilityProbeResponse
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	timeout := s.handshakeTimeout
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return zero, ctx.Err()
		}
		if remaining < timeout {
			timeout = remaining
		}
	}
	conn, err := s.Dial(raft.ServerAddress(address), timeout)
	if err != nil {
		return zero, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(timeout))
	}
	request, err := encodeCapabilityPayload(struct {
		Format  string `json:"format"`
		Version uint32 `json:"version"`
	}{Format: capabilityFrameFormat, Version: CapabilityVersion}, true)
	if err != nil {
		return zero, err
	}
	if _, err := conn.Write(request); err != nil {
		return zero, err
	}
	raw, err := readCapabilityPayload(conn)
	if err != nil {
		return zero, err
	}
	return decodeCapabilityResponse(raw)
}

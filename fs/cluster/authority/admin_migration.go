package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/fs/cluster"
)

const (
	MethodMigrationFence          = "authority.migration.fence"
	MethodMigrationFenceBegin     = "authority.migration.fence.begin"
	MethodMigrationClear          = "authority.migration.clear"
	MethodMigrationStatus         = "authority.migration.status"
	MethodMigrationOperationBegin = "authority.migration.operation.begin"
	MethodMigrationOperationEnd   = "authority.migration.operation.end"
	MethodMigrationOperationProof = "authority.migration.operation.proof"
	MigrationProofVersion         = uint32(1)
)

// MigrationQuiesceFunc must hold the filesystem mutation barrier for the
// complete callback. The callback is where the Authority cut is sampled and
// the durable fence is installed; the returned bytes are the callback-owned
// quiesce evidence (for example, files.QuiesceProof).
type MigrationQuiesceFunc func(context.Context, func() error) (json.RawMessage, error)

// MigrationFenceRequest carries the complete canonical fence. The handler
// never accepts a partial cut or an operator-provided status watermark.
//
// NativePreview is an optional operator-requested preview that must run inside
// the same filesystem quiesce barrier as the fence install. The server computes
// the canonical native-domain manifest identity from the quiesced files and
// installs the fence with that identity, so a later stopped-source plan can
// prove byte equality instead of trusting a pre-stop placeholder. When it is
// set, the request fence must not already carry a native migration ID.
type MigrationFenceRequest struct {
	Fence         MigrationFence                 `json:"fence"`
	NativePreview *MigrationNativePreviewRequest `json:"native_preview,omitempty"`
}

// MigrationNativePreviewDomain is one already-materialized native file to hash
// inside the fence barrier. SourcePath and Target are validated by the
// authority preview hook; Applied is the watermark the caller observed at the
// cut and must equal the live status domain watermark.
type MigrationNativePreviewDomain struct {
	Name       string `json:"name"`
	SourcePath string `json:"source_path"`
	Target     string `json:"target"`
	Applied    uint64 `json:"applied"`
}

// MigrationNativePreviewRequest binds the preview to one exact stable source
// cut. Source must equal the fence source the caller is about to install;
// AuthorityDigest is the canonical Authority migration source digest that the
// eventual conversion receipt will bind.
type MigrationNativePreviewRequest struct {
	Source          MigrationCut                   `json:"source"`
	AuthorityDigest string                         `json:"authority_digest"`
	Domains         []MigrationNativePreviewDomain `json:"domains"`
}

// MigrationNativePreviewResult is evidence only. Manifest is the canonical
// native manifest computed at the fence cut; it is not published by the
// server. A later stopped-source plan must reproduce ManifestID after locking
// the same files.
type MigrationNativePreviewResult struct {
	ManifestID     string          `json:"manifest_id"`
	ManifestSHA256 string          `json:"manifest_sha256"`
	Manifest       json.RawMessage `json:"manifest"`
}

// MigrationNativePreviewFunc runs inside the caller-owned quiesce barrier. It
// must not release that barrier or mutate member data.
type MigrationNativePreviewFunc func(context.Context, MigrationNativePreviewRequest) (MigrationNativePreviewResult, error)

type MigrationClearRequest struct {
	MigrationID string `json:"migration_id"`
}

// MigrationFenceBeginRequest carries a fence identity without a source cut and
// the exact operation token to hold after the fence retires the runtime. The
// serving Meta/Auth owner barrier samples the post-drain cut, installs the
// fence and begins the token inside that barrier; the caller never supplies a
// watermark it sampled before draining.
type MigrationFenceBeginRequest struct {
	MigrationID          string          `json:"migration_id"`
	AuthorityMigrationID string          `json:"authority_migration_id"`
	NativeMigrationID    string          `json:"native_migration_id"`
	Destination          MigrationEngine `json:"destination"`
	Token                string          `json:"token"`
}

// Template returns the canonical fence identity. The source cut is deliberately
// absent so the serving owner barrier fills it from its post-drain status.
func (r MigrationFenceBeginRequest) Template() MigrationFence {
	return MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: r.MigrationID, AuthorityMigrationID: r.AuthorityMigrationID,
		NativeMigrationID: r.NativeMigrationID, Destination: r.Destination,
	}
}

type MigrationOperationBeginRequest struct {
	MigrationID string `json:"migration_id"`
	Token       string `json:"token"`
}

type MigrationOperationEndRequest struct {
	Operation MigrationOperation `json:"operation"`
}

type MigrationOperationProofRequest struct {
	Operation MigrationOperation `json:"operation"`
}

type migrationOperationHandlers struct {
	begin          func(context.Context, string, string) (MigrationAdminResult, error)
	fenceBegin     func(context.Context, MigrationFence, string) (MigrationAdminResult, error)
	end            func(context.Context, MigrationOperation) (MigrationAdminResult, error)
	proof          func(context.Context, MigrationOperation) (MigrationAdminResult, error)
	deletionStatus func() (DeletionFence, bool)
	deletionEnd    func(context.Context, string, uint64) error
}

// MigrationOperationHandlers optionally replaces the durable operation
// callbacks used by AdminMigrationHandlerWithQuiesceAndOperations. The
// handler still owns admin-role checks and strict request decoding; callers
// use this hook only to keep a local owner barrier around the existing
// Begin/End RPC pair. A nil field retains Authority's direct callback.
type MigrationOperationHandlers struct {
	Begin func(context.Context, string, string) (MigrationAdminResult, error)
	// FenceBegin must install the supplied fence identity at the caller's
	// post-drain cut and begin the exact token inside the same owner barrier.
	// A nil field falls back to Authority's own one-call fence+hold primitive.
	FenceBegin func(context.Context, MigrationFence, string) (MigrationAdminResult, error)
	End        func(context.Context, MigrationOperation) (MigrationAdminResult, error)
	// Proof must sample owner evidence while the caller-owned local barrier is
	// still held. Authority itself has no owner barrier, so the default is
	// unavailable and never infers proof from status.
	Proof func(context.Context, MigrationOperation) (MigrationAdminResult, error)
}

// MigrationAdminResult is a diagnostic acknowledgement. Status is sampled
// after the durable operation; callers needing a linearized cut must use the
// fence operation's source cut, not this response as a quorum proof.
type MigrationAdminResult struct {
	Status          Status                        `json:"status"`
	Fence           *MigrationFence               `json:"fence,omitempty"`
	ProofVersion    uint32                        `json:"proof_version,omitempty"`
	Quiesced        bool                          `json:"quiesced,omitempty"`
	QuiesceEvidence json.RawMessage               `json:"quiesce_evidence,omitempty"`
	StableCut       MigrationCut                  `json:"stable_cut,omitempty"`
	DomainApplied   map[string]uint64             `json:"domain_applied,omitempty"`
	AuthorityStatus Status                        `json:"authority_status,omitempty"`
	Operation       *MigrationOperation           `json:"operation,omitempty"`
	NativePreview   *MigrationNativePreviewResult `json:"native_preview,omitempty"`
}

// ValidateMigrationOperationBeginResult validates the authenticated response
// returned by a durable BeginMigrationOperation RPC without reopening the
// source database. The response must carry the exact held token and the same
// immutable base-fence digest as the caller's operation.
func ValidateMigrationOperationBeginResult(result MigrationAdminResult, operation MigrationOperation) error {
	if result.Fence == nil || result.Operation == nil {
		return fmt.Errorf("%w: operation begin response lacks fence or operation", ErrMigrationMismatch)
	}
	if *result.Operation != operation || result.Fence.OperationToken != operation.Token || result.Fence.MigrationID != operation.MigrationID {
		return fmt.Errorf("%w: operation begin response differs from requested operation", ErrMigrationMismatch)
	}
	return validateMigrationOperationFenceDigest(*result.Fence, operation)
}

// ValidateMigrationOperationEndResult validates the authenticated response
// returned after EndMigrationOperation. End removes only the token; the
// immutable migration fence and its base digest must remain present. This
// helper is live-safe and never performs an offline bbolt read.
func ValidateMigrationOperationEndResult(result MigrationAdminResult, operation MigrationOperation) error {
	if result.Fence == nil || result.Operation != nil {
		return fmt.Errorf("%w: operation end response has an invalid fence/operation", ErrMigrationMismatch)
	}
	if result.Fence.MigrationID != operation.MigrationID || result.Fence.OperationToken != "" {
		return fmt.Errorf("%w: operation end response still carries an operation token", ErrMigrationMismatch)
	}
	return validateMigrationOperationFenceDigest(*result.Fence, operation)
}

// ValidateMigrationOperationProofResult validates an authenticated owner
// evidence response. The response must carry the exact held operation and
// fence, plus callback-scoped non-null JSON evidence. Status alone is never a
// proof substitute.
func ValidateMigrationOperationProofResult(result MigrationAdminResult, operation MigrationOperation) error {
	if result.Fence == nil || result.Operation == nil || *result.Operation != operation || result.Fence.OperationToken != operation.Token || result.Fence.MigrationID != operation.MigrationID {
		return fmt.Errorf("%w: operation proof response differs from requested operation", ErrMigrationMismatch)
	}
	if err := validateMigrationOperationFenceDigest(*result.Fence, operation); err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(result.QuiesceEvidence)
	if !result.Quiesced || result.ProofVersion != MigrationProofVersion || len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || !json.Valid(trimmed) {
		return fmt.Errorf("%w: operation proof response lacks callback-scoped evidence", ErrMigrationMismatch)
	}
	return nil
}

func validateMigrationOperationFenceDigest(fence MigrationFence, operation MigrationOperation) error {
	if operation.FenceSHA256 == "" {
		return fmt.Errorf("%w: operation fence digest is required", ErrMigrationMismatch)
	}
	digest, err := MigrationFenceSHA256(fence)
	if err != nil {
		return fmt.Errorf("%w: validate operation fence: %v", ErrMigrationMismatch, err)
	}
	if digest != operation.FenceSHA256 {
		return fmt.Errorf("%w: operation fence digest differs", ErrMigrationMismatch)
	}
	return nil
}

// AdminMigrationHandler exposes durable migration fence control to an
// authenticated admin. It does not quiesce native filesystems; Meta/Auth
// assembly must run Files.Quiesce around this operation before claiming a
// target-before-write proof.
func AdminMigrationHandler(a *Authority) cluster.RPCHandler {
	return adminMigrationHandler(
		func(ctx context.Context, fence MigrationFence) (MigrationAdminResult, error) {
			if a == nil {
				return MigrationAdminResult{}, errors.New("authority migration service is unavailable")
			}
			err := a.InstallMigrationFence(ctx, fence)
			return migrationAdminResult(a), err
		},
		nil,
		func(ctx context.Context, migrationID string) (MigrationAdminResult, error) {
			if a == nil {
				return MigrationAdminResult{}, errors.New("authority migration service is unavailable")
			}
			err := a.ClearMigrationFence(ctx, migrationID)
			return migrationAdminResult(a), err
		},
		func() MigrationAdminResult {
			if a == nil {
				return MigrationAdminResult{}
			}
			return migrationAdminResult(a)
		},
		migrationOperationHandlersFor(a),
	)
}

// AdminMigrationHandlerWithQuiesce binds the Authority fence to a caller-owned
// filesystem mutation barrier. The returned fence response records the stable
// source cut observed before InstallMigrationFence retired the runtime. Its
// post-fence status remains diagnostic and is never used as that stable cut.
// The quiesce callback must return non-empty valid JSON evidence after the
// callback succeeds. A nil quiesce callback fails closed for fence while
// leaving authenticated clear/status available for post-fence lifecycle work.
func AdminMigrationHandlerWithQuiesce(a *Authority, quiesce MigrationQuiesceFunc) cluster.RPCHandler {
	return AdminMigrationHandlerWithQuiesceAndOperations(a, quiesce, MigrationOperationHandlers{})
}

// AdminMigrationHandlerWithQuiesceAndNativePreview is the operation-free form
// of the preview-aware owner barrier.
func AdminMigrationHandlerWithQuiesceAndNativePreview(a *Authority, quiesce MigrationQuiesceFunc, preview MigrationNativePreviewFunc) cluster.RPCHandler {
	return adminMigrationHandlerWithQuiesce(a, quiesce, MigrationOperationHandlers{}, preview)
}

// AdminMigrationHandlerWithQuiesceAndOperations is the owner-barrier form of
// the authenticated migration handler with optional durable operation
// callbacks. Fence/clear/status behavior and all operation request parsing
// remain identical to AdminMigrationHandlerWithQuiesce. Custom callbacks are
// called only after the existing admin-role and strict JSON checks, and a
// missing callback field falls back to the direct Authority operation.
func AdminMigrationHandlerWithQuiesceAndOperations(a *Authority, quiesce MigrationQuiesceFunc, custom MigrationOperationHandlers) cluster.RPCHandler {
	return adminMigrationHandlerWithQuiesce(a, quiesce, custom, nil)
}

// AdminMigrationHandlerWithQuiesceAndOperationsAndNativePreview also allows a
// fence request to ask the server to hash operator-supplied native files
// inside the same quiesce barrier and install the fence with that exact
// identity. This is what lets production record a real native migration ID
// before the native databases are stopped; the later stopped-source plan must
// reproduce the same ID or fail closed.
func AdminMigrationHandlerWithQuiesceAndOperationsAndNativePreview(a *Authority, quiesce MigrationQuiesceFunc, custom MigrationOperationHandlers, preview MigrationNativePreviewFunc) cluster.RPCHandler {
	return adminMigrationHandlerWithQuiesce(a, quiesce, custom, preview)
}

func adminMigrationHandlerWithQuiesce(a *Authority, quiesce MigrationQuiesceFunc, custom MigrationOperationHandlers, preview MigrationNativePreviewFunc) cluster.RPCHandler {
	operations := mergeMigrationOperationHandlers(a, custom)
	if a == nil {
		return adminMigrationHandler(nil, nil, nil, nil, operations)
	}
	if quiesce == nil {
		return adminMigrationHandler(
			func(context.Context, MigrationFence) (MigrationAdminResult, error) {
				return MigrationAdminResult{}, fmt.Errorf("%w: filesystem quiesce service is unavailable", ErrNotReady)
			},
			nil,
			func(ctx context.Context, migrationID string) (MigrationAdminResult, error) {
				err := a.ClearMigrationFence(ctx, migrationID)
				return migrationAdminResult(a), err
			},
			func() MigrationAdminResult { return migrationAdminResult(a) },
			operations,
		)
	}
	install := func(ctx context.Context, fence MigrationFence) (MigrationAdminResult, error) {
		return installMigrationFenceBarrier(ctx, a, quiesce, fence, nil, nil)
	}
	var installNative func(context.Context, MigrationFence, MigrationNativePreviewRequest) (MigrationAdminResult, error)
	if preview != nil {
		installNative = func(ctx context.Context, fence MigrationFence, request MigrationNativePreviewRequest) (MigrationAdminResult, error) {
			return installMigrationFenceBarrier(ctx, a, quiesce, fence, &request, preview)
		}
	}
	return adminMigrationHandler(
		install,
		installNative,
		func(ctx context.Context, migrationID string) (MigrationAdminResult, error) {
			err := a.ClearMigrationFence(ctx, migrationID)
			return migrationAdminResult(a), err
		},
		func() MigrationAdminResult { return migrationAdminResult(a) },
		operations,
	)
}

// installMigrationFenceBarrier performs the stable-cut proof and optional
// native-identity preview under one caller-owned quiesce barrier. A preview
// cannot be combined with an operator-supplied native ID: the server computes
// that identity from the quiesced files and the exact requested cut.
func installMigrationFenceBarrier(ctx context.Context, a *Authority, quiesce MigrationQuiesceFunc, fence MigrationFence, previewRequest *MigrationNativePreviewRequest, preview MigrationNativePreviewFunc) (MigrationAdminResult, error) {
	var stable Status
	var proof MigrationAdminResult
	var previewResult *MigrationNativePreviewResult
	if previewRequest != nil {
		if preview == nil {
			return MigrationAdminResult{}, fmt.Errorf("%w: native preview service is unavailable", ErrNotReady)
		}
		if fence.NativeMigrationID != "" {
			return MigrationAdminResult{}, fmt.Errorf("%w: native preview requires an empty fence native migration id", ErrMigrationMismatch)
		}
		if err := validateMigrationNativePreviewFence(fence); err != nil {
			return MigrationAdminResult{}, err
		}
		if err := validateMigrationNativePreviewRequest(*previewRequest); err != nil {
			return MigrationAdminResult{}, err
		}
		if previewRequest.Source != fence.Source {
			return MigrationAdminResult{}, fmt.Errorf("%w: native preview source differs from the fence source", ErrMigrationMismatch)
		}
	}
	quiesceEvidence, err := quiesce(ctx, func() error {
		if previewRequest != nil {
			result, err := preview(ctx, *previewRequest)
			if err != nil {
				return err
			}
			if err := validateMigrationNativePreviewResult(*previewRequest, result); err != nil {
				return err
			}
			fence.NativeMigrationID = result.ManifestID
			previewResult = &result
		}
		if existing, ok := a.MigrationFence(); ok {
			if existing != fence {
				return fmt.Errorf("%w: a different migration fence is already active", ErrMigrationFenced)
			}
			// A process may crash after InstallMigrationFence has durably
			// retired the runtime but before the operator receives the
			// evidence. The same canonical fence is idempotent; retry it
			// before sampling the now-inactive diagnostic status.
			if err := a.InstallMigrationFence(ctx, fence); err != nil {
				return err
			}
			stable = a.Status()
			copy := fence
			proof = MigrationAdminResult{
				Status: stable, Fence: &copy, ProofVersion: MigrationProofVersion,
				Quiesced: true, StableCut: fence.Source,
				DomainApplied: cloneDomainApplied(stable.DomainApplied), AuthorityStatus: stable,
			}
			return nil
		}
		stable = a.Status()
		if stable.Role != Leader || !stable.Active || stable.Pending || stable.Last != stable.Committed || stable.Committed != stable.Applied {
			return fmt.Errorf("%w: migration proof requires an active stable Authority cut", ErrNotReady)
		}
		if !migrationFenceForCut(fence, stable) {
			return fmt.Errorf("%w: fence source cut differs from the stable Authority status", ErrMigrationMismatch)
		}
		if err := a.InstallMigrationFence(ctx, fence); err != nil {
			return err
		}
		copy := fence
		proof = MigrationAdminResult{
			Status:          a.Status(),
			Fence:           &copy,
			ProofVersion:    MigrationProofVersion,
			Quiesced:        true,
			StableCut:       fence.Source,
			DomainApplied:   cloneDomainApplied(stable.DomainApplied),
			AuthorityStatus: stable,
		}
		return nil
	})
	if err == nil {
		trimmed := bytes.TrimSpace(quiesceEvidence)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || !json.Valid(trimmed) {
			return proof, fmt.Errorf("%w: quiesce callback returned invalid evidence", ErrMigrationMismatch)
		}
		proof.QuiesceEvidence = append([]byte(nil), quiesceEvidence...)
		proof.NativePreview = previewResult
	}
	return proof, err
}

// validateMigrationNativePreviewFence checks the immutable fence identity
// while allowing the native migration ID to stay empty until the preview fills
// it. The source cut is operator-supplied here because the preview must be
// computed at exactly that cut.
func validateMigrationNativePreviewFence(fence MigrationFence) error {
	if fence.Format != migrationFenceFormat || fence.FormatVersion != migrationFenceVersion {
		return fmt.Errorf("%w: unsupported migration fence format", ErrMigrationMismatch)
	}
	if !migrationIDPattern.MatchString(fence.MigrationID) || !migrationIDPattern.MatchString(fence.AuthorityMigrationID) {
		return fmt.Errorf("%w: invalid migration fence identity", ErrMigrationMismatch)
	}
	if err := validatePlayableEngine(consensusEngine{ID: fence.Destination.Engine, Version: fence.Destination.Version}); err != nil {
		return err
	}
	if err := validateMigrationCut(fence.Source); err != nil {
		return err
	}
	if fence.OperationToken != "" {
		return fmt.Errorf("%w: native preview fence must not carry an operation token", ErrMigrationMismatch)
	}
	return nil
}

func validateMigrationNativePreviewRequest(request MigrationNativePreviewRequest) error {
	if err := validateMigrationCut(request.Source); err != nil {
		return err
	}
	if !isLowerHex(request.AuthorityDigest, 64) || len(request.Domains) == 0 {
		return fmt.Errorf("%w: native preview requires a source digest and at least one domain", ErrMigrationMismatch)
	}
	seenName, seenTarget := map[string]struct{}{}, map[string]struct{}{}
	for _, domain := range request.Domains {
		if domain.Name == "" || domain.SourcePath == "" || domain.Target == "" {
			return fmt.Errorf("%w: incomplete native preview domain", ErrMigrationMismatch)
		}
		if _, ok := seenName[domain.Name]; ok {
			return fmt.Errorf("%w: duplicate native preview domain %q", ErrMigrationMismatch, domain.Name)
		}
		if _, ok := seenTarget[domain.Target]; ok {
			return fmt.Errorf("%w: duplicate native preview target %q", ErrMigrationMismatch, domain.Target)
		}
		seenName[domain.Name], seenTarget[domain.Target] = struct{}{}, struct{}{}
	}
	return nil
}

func validateMigrationNativePreviewResult(request MigrationNativePreviewRequest, result MigrationNativePreviewResult) error {
	if !migrationIDPattern.MatchString(result.ManifestID) || !isLowerHex(result.ManifestSHA256, 64) || len(result.Manifest) == 0 {
		return fmt.Errorf("%w: malformed native preview result", ErrMigrationMismatch)
	}
	sum := sha256.Sum256(result.Manifest)
	if hex.EncodeToString(sum[:]) != result.ManifestSHA256 {
		return fmt.Errorf("%w: native preview manifest digest differs", ErrMigrationMismatch)
	}
	var identity struct {
		MigrationID string `json:"migration_id"`
		Source      struct {
			ClusterID       string `json:"cluster_id"`
			NodeID          string `json:"node_id"`
			Incarnation     string `json:"incarnation"`
			Epoch           uint64 `json:"epoch"`
			Last            uint64 `json:"last"`
			Committed       uint64 `json:"committed"`
			Applied         uint64 `json:"applied"`
			HeadHash        string `json:"head_hash"`
			AuthorityDigest string `json:"authority_digest"`
		} `json:"source"`
	}
	if err := json.Unmarshal(result.Manifest, &identity); err != nil || identity.MigrationID != result.ManifestID ||
		identity.Source.ClusterID != request.Source.ClusterID || identity.Source.NodeID != request.Source.NodeID ||
		identity.Source.Incarnation != request.Source.Incarnation || identity.Source.Epoch != request.Source.Epoch ||
		identity.Source.Last != request.Source.Last || identity.Source.Committed != request.Source.Committed ||
		identity.Source.Applied != request.Source.Applied || identity.Source.HeadHash != request.Source.HeadHash ||
		identity.Source.AuthorityDigest != request.AuthorityDigest {
		return fmt.Errorf("%w: native preview manifest is not bound to the requested cut", ErrMigrationMismatch)
	}
	return nil
}

func migrationOperationHandlersFor(a *Authority) migrationOperationHandlers {
	return mergeMigrationOperationHandlers(a, MigrationOperationHandlers{})
}

func mergeMigrationOperationHandlers(a *Authority, custom MigrationOperationHandlers) migrationOperationHandlers {
	operations := migrationOperationHandlers{begin: custom.Begin, fenceBegin: custom.FenceBegin, end: custom.End}
	operations.proof = custom.Proof
	if operations.begin == nil {
		operations.begin = func(ctx context.Context, migrationID, token string) (MigrationAdminResult, error) {
			if a == nil {
				return MigrationAdminResult{}, errors.New("authority migration service is unavailable")
			}
			operation, err := a.BeginMigrationOperation(ctx, migrationID, token)
			result := migrationAdminResult(a)
			result.Operation = &operation
			return result, err
		}
	}
	if operations.fenceBegin == nil {
		operations.fenceBegin = func(ctx context.Context, fence MigrationFence, token string) (MigrationAdminResult, error) {
			if a == nil {
				return MigrationAdminResult{}, errors.New("authority migration service is unavailable")
			}
			operation, err := a.FenceAndBeginMigrationOperation(ctx, fence, token)
			if err != nil {
				return MigrationAdminResult{}, err
			}
			result := migrationAdminResult(a)
			result.Operation = &operation
			return result, nil
		}
	}
	if operations.end == nil {
		operations.end = func(ctx context.Context, operation MigrationOperation) (MigrationAdminResult, error) {
			if a == nil {
				return MigrationAdminResult{}, errors.New("authority migration service is unavailable")
			}
			err := a.EndMigrationOperation(ctx, operation)
			return migrationAdminResult(a), err
		}
	}
	if a != nil && operations.deletionStatus == nil {
		operations.deletionStatus = func() (DeletionFence, bool) {
			return a.DeletionFenceState()
		}
	}
	if operations.deletionEnd == nil {
		operations.deletionEnd = func(ctx context.Context, id string, epoch uint64) error {
			if a == nil {
				return errors.New("authority deletion fence service is unavailable")
			}
			return a.EndDeletionFence(ctx, id, epoch)
		}
	}
	return operations
}

func migrationAdminResult(a *Authority) MigrationAdminResult {
	result := MigrationAdminResult{Status: a.Status()}
	if fence, ok := a.MigrationFence(); ok {
		result.Fence = &fence
		if fence.OperationToken != "" {
			if operation, err := migrationOperationForFence(fence); err == nil {
				result.Operation = &operation
			}
		}
	}
	return result
}

func adminMigrationHandler(
	install func(context.Context, MigrationFence) (MigrationAdminResult, error),
	installNative func(context.Context, MigrationFence, MigrationNativePreviewRequest) (MigrationAdminResult, error),
	clear func(context.Context, string) (MigrationAdminResult, error),
	status func() MigrationAdminResult,
	operation ...migrationOperationHandlers,
) cluster.RPCHandler {
	var operations migrationOperationHandlers
	if len(operation) != 0 {
		operations = operation[0]
	}
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !hasPrincipalRole(p, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "migration administration requires admin role")
		}
		switch method {
		case MethodMigrationFence:
			var request MigrationFenceRequest
			if err := decodeMigrationObject(raw, &request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid authority migration fence request")
			}
			if request.NativePreview != nil {
				if installNative == nil {
					return nil, cluster.Error(cluster.CodeInvalidArgument, "native preview requires a filesystem quiesce barrier and preview service")
				}
				result, err := installNative(ctx, request.Fence, *request.NativePreview)
				return result, migrationRPCError(err)
			}
			if install == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority migration service is unavailable")
			}
			result, err := install(ctx, request.Fence)
			return result, migrationRPCError(err)
		case MethodMigrationFenceBegin:
			if operations.fenceBegin == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority migration fence begin service is unavailable")
			}
			var request MigrationFenceBeginRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.Token == "" {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid authority migration fence begin request")
			}
			result, err := operations.fenceBegin(ctx, request.Template(), request.Token)
			if err == nil {
				if result.Operation == nil {
					err = fmt.Errorf("%w: fence begin response lacks operation", ErrMigrationMismatch)
				} else if validateErr := ValidateMigrationOperationBeginResult(result, *result.Operation); validateErr != nil {
					err = validateErr
				}
			}
			return result, migrationRPCError(err)
		case MethodMigrationClear:
			if clear == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority migration service is unavailable")
			}
			var request MigrationClearRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.MigrationID == "" {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid authority migration clear request")
			}
			result, err := clear(ctx, request.MigrationID)
			return result, migrationRPCError(err)
		case MethodMigrationStatus:
			if status == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority migration service is unavailable")
			}
			if err := requireEmptyObject(raw); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one empty authority migration status request required")
			}
			return status(), nil
		case MethodDeletionFenceStatus:
			if operations.deletionStatus == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority deletion fence service is unavailable")
			}
			if err := requireEmptyObject(raw); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one empty deletion fence status request required")
			}
			result := DeletionFenceAdminResult{}
			if fence, active := operations.deletionStatus(); active {
				copy := fence
				result.Fence = &copy
			}
			return result, nil
		case MethodDeletionFenceEnd:
			if operations.deletionEnd == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority deletion fence service is unavailable")
			}
			var request DeletionFenceEndRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.ID == "" || request.Epoch == 0 {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid deletion fence end request")
			}
			err := operations.deletionEnd(ctx, request.ID, request.Epoch)
			result := DeletionFenceAdminResult{}
			if operations.deletionStatus != nil {
				if fence, active := operations.deletionStatus(); active {
					copy := fence
					result.Fence = &copy
				}
			}
			return result, deletionFenceAdminError(err)
		case MethodMigrationOperationBegin:
			if operations.begin == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority migration operation service is unavailable")
			}
			var request MigrationOperationBeginRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.MigrationID == "" || request.Token == "" {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid authority migration operation begin request")
			}
			result, err := operations.begin(ctx, request.MigrationID, request.Token)
			return result, migrationRPCError(err)
		case MethodMigrationOperationEnd:
			if operations.end == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority migration operation service is unavailable")
			}
			var request MigrationOperationEndRequest
			if err := decodeMigrationObject(raw, &request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid authority migration operation end request")
			}
			result, err := operations.end(ctx, request.Operation)
			return result, migrationRPCError(err)
		case MethodMigrationOperationProof:
			if operations.proof == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority migration operation proof service is unavailable")
			}
			var request MigrationOperationProofRequest
			if err := decodeMigrationObject(raw, &request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid authority migration operation proof request")
			}
			result, err := operations.proof(ctx, request.Operation)
			if err == nil {
				if validateErr := ValidateMigrationOperationProofResult(result, request.Operation); validateErr != nil {
					err = validateErr
				}
			}
			return result, migrationRPCError(err)
		default:
			return nil, cluster.Error(cluster.CodeNotFound, "unknown authority migration method")
		}
	}
}

func deletionFenceAdminError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return cluster.Error(cluster.CodeUnavailable, err.Error())
	case errors.Is(err, ErrDeletionFenceMismatch), errors.Is(err, ErrDeletionFenceNotFound):
		return cluster.Error(cluster.CodeConflict, err.Error())
	default:
		return cluster.Error(cluster.CodeUnavailable, err.Error())
	}
}

func decodeMigrationObject(raw json.RawMessage, value any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return errors.New("JSON object required")
	}
	if err := rejectDuplicateJSONKeys(trimmed); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	return requireRawEOF(decoder)
}

func migrationRPCError(err error) error {
	if err == nil {
		return nil
	}
	var remote *cluster.RPCError
	if errors.As(err, &remote) {
		return remote
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, ErrMigrationMismatch):
		return cluster.Error(cluster.CodeInvalidArgument, err.Error())
	case errors.Is(err, ErrDiverged):
		return cluster.Error(cluster.CodeConflict, err.Error())
	case errors.Is(err, ErrMigrationFenced):
		return cluster.Error(cluster.CodeConflict, err.Error())
	case errors.Is(err, ErrMigrationOperationHeld), errors.Is(err, ErrMigrationOperationNotFound):
		return cluster.Error(cluster.CodeConflict, err.Error())
	case errors.Is(err, ErrNotLeader), errors.Is(err, ErrNotReady), errors.Is(err, ErrIndeterminate), errors.Is(err, ErrClosed):
		return cluster.Error(cluster.CodeUnavailable, err.Error())
	default:
		return cluster.Error(cluster.CodeInternal, fmt.Sprintf("authority migration: %v", err))
	}
}

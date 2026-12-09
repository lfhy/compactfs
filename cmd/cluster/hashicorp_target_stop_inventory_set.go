package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// HashiCorpTargetStopInventorySet owns the deterministic per-member boundary
// between authenticated target-stop supervisors and started-rollback proof
// consumption. The supervisors remain caller-owned; this adapter only binds
// their requests and returned markers to one immutable target manifest.
type HashiCorpTargetStopInventorySet struct {
	Manifest    cm.HashiCorpTargetManifest
	Supervisors map[string]HashiCorpTargetStopSupervisor
	// ParallelStop opts into concurrently running the independent target-owned
	// Stop callbacks. The default is false to preserve the legacy canonical
	// serial lifecycle. When enabled, every Stop callback is joined before the
	// first manifest-order error is returned; inventory still runs only after
	// every member has stopped successfully.
	ParallelStop bool
	// ParallelComplete opts into concurrently publishing independent completion
	// markers after the shared inventory boundary. The default is false to
	// preserve the canonical serial completion order. When enabled, callbacks
	// are capped at four workers, all are joined, and errors are selected in
	// manifest order. Callers must provide disjoint completion directories.
	ParallelComplete bool
	// InventoryDigests is an optional caller-owned batch reader. When set,
	// RunAllStoppedThenInventory invokes it once after every member has a
	// stopped marker, then gives the resulting full inventory and stable
	// projection digests to each supervisor. This avoids rescanning the whole
	// target state tree once per member while preserving per-member completion
	// bindings.
	InventoryDigests func(context.Context) (cm.HashiCorpTargetStateDigests, error)
}

const maxParallelHashiCorpTargetStops = 4

// NewHashiCorpTargetStopInventorySetWithStateDirectories assembles the typed
// stop set with one deferred, aggregate state inventory reader. The caller
// still owns every authenticated RPC, process lifecycle callback and
// completion/intent directory; state directories are accepted only through
// this explicit manifest-bound map and are not inferred from a target path.
func NewHashiCorpTargetStopInventorySetWithStateDirectories(manifest cm.HashiCorpTargetManifest, supervisors map[string]HashiCorpTargetStopSupervisor, stateDirectories map[string]string, now func() time.Time) (HashiCorpTargetStopInventorySet, error) {
	set, err := NewHashiCorpTargetStopInventorySet(manifest, supervisors)
	if err != nil {
		return set, err
	}
	reader, err := NewHashiCorpTargetStateInventoryReader(manifest, stateDirectories, now)
	if err != nil {
		return set, err
	}
	set.InventoryDigests = reader.Read
	return set, nil
}

// NewHashiCorpTargetStopInventorySet validates and copies an exact
// manifest-member supervisor set. Every supervisor must require a canonical
// post-stop inventory, so a legacy stop-only marker can never enter the
// started-rollback completion path.
func NewHashiCorpTargetStopInventorySet(manifest cm.HashiCorpTargetManifest, supervisors map[string]HashiCorpTargetStopSupervisor) (HashiCorpTargetStopInventorySet, error) {
	var set HashiCorpTargetStopInventorySet
	if err := cm.ValidateHashiCorpTargetManifest(manifest); err != nil {
		return set, fmt.Errorf("%w: validate target manifest for stop inventory set: %v", ErrMigrationRolloutProof, err)
	}
	if len(supervisors) != len(manifest.Members) {
		return set, fmt.Errorf("%w: target supervisor set has %d members, want %d", ErrMigrationRolloutProof, len(supervisors), len(manifest.Members))
	}
	known := make(map[string]cm.HashiCorpTargetMember, len(manifest.Members))
	for _, member := range manifest.Members {
		known[member.NodeID] = member
	}
	copied := make(map[string]HashiCorpTargetStopSupervisor, len(supervisors))
	for memberID, supervisor := range supervisors {
		member, ok := known[memberID]
		if !ok {
			return set, fmt.Errorf("%w: target supervisor set has unknown member %q", ErrMigrationRolloutProof, memberID)
		}
		if !supervisor.RequireInventory {
			return set, fmt.Errorf("%w: target supervisor for member %q must require inventory", ErrMigrationRolloutProof, memberID)
		}
		if err := cm.ValidateHashiCorpTargetStopRequest(supervisor.Request); err != nil {
			return set, fmt.Errorf("%w: validate target stop request for member %q: %v", ErrMigrationRolloutProof, memberID, err)
		}
		if supervisor.Request.MemberID != member.NodeID {
			return set, fmt.Errorf("%w: target stop request member differs for %q", ErrMigrationRolloutProof, memberID)
		}
		copied[memberID] = supervisor
	}
	manifestCopy := manifest
	manifestCopy.Members = append([]cm.HashiCorpTargetMember(nil), manifest.Members...)
	set.Manifest = manifestCopy
	set.Supervisors = copied
	return set, nil
}

// Run invokes each supervisor in the manifest's canonical member order. A
// persisted completion is returned idempotently by the supervisor itself;
// retries therefore do not require the target process or RPC endpoint to be
// alive. Every result is checked against its exact intent, member, caller and
// inventory before being exposed to the rollback proof adapter.
func (s HashiCorpTargetStopInventorySet) Run(ctx context.Context) ([]MigrationStartedRollbackTargetCompletion, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: target stop inventory set context is nil", ErrMigrationRolloutState)
	}
	if err := cm.ValidateHashiCorpTargetManifest(s.Manifest); err != nil {
		return nil, fmt.Errorf("%w: validate target manifest for stop inventory run: %v", ErrMigrationRolloutProof, err)
	}
	if len(s.Supervisors) != len(s.Manifest.Members) {
		return nil, fmt.Errorf("%w: target supervisor set changed after construction", ErrMigrationRolloutProof)
	}
	completions := make([]MigrationStartedRollbackTargetCompletion, 0, len(s.Manifest.Members))
	for _, member := range s.Manifest.Members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		supervisor, ok := s.Supervisors[member.NodeID]
		if !ok {
			return nil, fmt.Errorf("%w: target supervisor is missing for member %q", ErrMigrationRolloutProof, member.NodeID)
		}
		request := supervisor.Request
		intent, err := cm.LoadHashiCorpTargetStopIntent(request.IntentPath)
		if err != nil {
			return nil, fmt.Errorf("%w: load target stop intent for member %q: %v", ErrMigrationRolloutProof, member.NodeID, err)
		}
		intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
		if err != nil {
			return nil, fmt.Errorf("%w: hash target stop intent for member %q: %v", ErrMigrationRolloutProof, member.NodeID, err)
		}
		if request.IntentSHA256 != intentSHA {
			return nil, fmt.Errorf("%w: target stop request digest differs for member %q", ErrMigrationRolloutProof, member.NodeID)
		}
		if err := validateHashiCorpTargetStopIntentMember(intent, s.Manifest, member); err != nil {
			return nil, err
		}
		completion, err := supervisor.Run(ctx)
		if err != nil {
			return nil, err
		}
		if completion.MemberID != member.NodeID || completion.IntentPath != request.IntentPath || completion.StopIntentSHA256 != intentSHA || completion.SupervisorID != request.CallerID {
			return nil, fmt.Errorf("%w: target stop completion differs for member %q", ErrMigrationRolloutProof, member.NodeID)
		}
		if completion.AcceptedAt == "" || completion.TargetStateInventorySHA256 == "" || completion.TargetStateStableSHA256 == "" {
			return nil, fmt.Errorf("%w: target stop completion lacks accepted or inventory evidence for member %q", ErrMigrationRolloutProof, member.NodeID)
		}
		if _, err := cm.MarshalHashiCorpTargetStopCompletion(completion); err != nil {
			return nil, fmt.Errorf("%w: validate target stop completion for member %q: %v", ErrMigrationRolloutProof, member.NodeID, err)
		}
		completions = append(completions, MigrationStartedRollbackTargetCompletion{
			MemberID: member.NodeID, Identity: member.Incarnation, StopIntentSHA256: intentSHA, Completion: completion,
		})
	}
	return completions, nil
}

// RunAllStoppedThenInventory first completes the target-owned stop boundary
// for every manifest member in canonical order, then collects every inventory
// and publishes completion markers in a second canonical pass. A stopped
// marker makes the first pass retryable without redialing an exited target;
// this remains caller-owned same-host lifecycle evidence and does not perform
// Authority End, quarantine, serving release, cross-directory atomicity,
// cross-host or power-loss recovery.
func (s HashiCorpTargetStopInventorySet) RunAllStoppedThenInventory(ctx context.Context) ([]MigrationStartedRollbackTargetCompletion, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: target stop inventory set context is nil", ErrMigrationRolloutState)
	}
	if err := cm.ValidateHashiCorpTargetManifest(s.Manifest); err != nil {
		return nil, fmt.Errorf("%w: validate target manifest for two-phase stop inventory run: %v", ErrMigrationRolloutProof, err)
	}
	if len(s.Supervisors) != len(s.Manifest.Members) {
		return nil, fmt.Errorf("%w: target supervisor set changed after construction", ErrMigrationRolloutProof)
	}
	type stoppedMember struct {
		member     cm.HashiCorpTargetMember
		supervisor HashiCorpTargetStopSupervisor
		request    cm.HashiCorpTargetStopRequest
		intentSHA  string
		accepted   cm.HashiCorpTargetStopAccepted
		exitStatus int
	}
	stopped := make([]stoppedMember, len(s.Manifest.Members))
	for index, member := range s.Manifest.Members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		supervisor, ok := s.Supervisors[member.NodeID]
		if !ok {
			return nil, fmt.Errorf("%w: target supervisor is missing for member %q", ErrMigrationRolloutProof, member.NodeID)
		}
		request := supervisor.Request
		intent, err := cm.LoadHashiCorpTargetStopIntent(request.IntentPath)
		if err != nil {
			return nil, fmt.Errorf("%w: load target stop intent for member %q: %v", ErrMigrationRolloutProof, member.NodeID, err)
		}
		intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
		if err != nil {
			return nil, fmt.Errorf("%w: hash target stop intent for member %q: %v", ErrMigrationRolloutProof, member.NodeID, err)
		}
		if request.IntentSHA256 != intentSHA {
			return nil, fmt.Errorf("%w: target stop request digest differs for member %q", ErrMigrationRolloutProof, member.NodeID)
		}
		if err := validateHashiCorpTargetStopIntentMember(intent, s.Manifest, member); err != nil {
			return nil, err
		}
		stopped[index] = stoppedMember{member: member, supervisor: supervisor, request: request, intentSHA: intentSHA}
	}
	if s.ParallelStop {
		stopErrors := make([]error, len(stopped))
		jobs := make(chan int)
		workerCount := len(stopped)
		if workerCount > maxParallelHashiCorpTargetStops {
			workerCount = maxParallelHashiCorpTargetStops
		}
		var stopWG sync.WaitGroup
		stopWG.Add(workerCount)
		for worker := 0; worker < workerCount; worker++ {
			go func(index int) {
				defer stopWG.Done()
				for index := range jobs {
					item := &stopped[index]
					item.accepted, item.exitStatus, stopErrors[index] = item.supervisor.Stop(ctx)
					if stopErrors[index] != nil {
						stopErrors[index] = fmt.Errorf("%w: stop target member %q: %v", ErrMigrationRolloutProof, item.member.NodeID, stopErrors[index])
					}
				}
			}(worker)
		}
		for index := range stopped {
			jobs <- index
		}
		close(jobs)
		stopWG.Wait()
		for _, err := range stopErrors {
			if err != nil {
				return nil, err
			}
		}
	} else {
		for index := range stopped {
			item := &stopped[index]
			var err error
			item.accepted, item.exitStatus, err = item.supervisor.Stop(ctx)
			if err != nil {
				return nil, fmt.Errorf("%w: stop target member %q: %v", ErrMigrationRolloutProof, item.member.NodeID, err)
			}
		}
	}
	completions := make([]MigrationStartedRollbackTargetCompletion, 0, len(stopped))
	var batchInventory cm.HashiCorpTargetStateDigests
	batchInventoryReady := false
	if s.InventoryDigests != nil {
		needsInventory := false
		for _, item := range stopped {
			_, loadErr := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(item.supervisor.CompletionDirectory))
			if errors.Is(loadErr, os.ErrNotExist) {
				needsInventory = true
				break
			}
		}
		if needsInventory {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var err error
			batchInventory, err = s.InventoryDigests(ctx)
			if err != nil {
				return nil, fmt.Errorf("%w: batch target inventory: %v", ErrMigrationRolloutProof, err)
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := validateTargetStateDigests("batch target post-stop", batchInventory); err != nil {
				return nil, err
			}
			batchInventoryReady = true
		}
	}
	completeOne := func(index int) (MigrationStartedRollbackTargetCompletion, error) {
		var zero MigrationStartedRollbackTargetCompletion
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		item := &stopped[index]
		var completion cm.HashiCorpTargetStopCompletion
		var err error
		if s.InventoryDigests != nil && batchInventoryReady {
			completion, err = item.supervisor.CompleteWithInventory(ctx, item.accepted, item.exitStatus, batchInventory)
		} else {
			completion, err = item.supervisor.Complete(ctx, item.accepted, item.exitStatus)
		}
		if err != nil {
			return zero, fmt.Errorf("%w: complete target member %q: %v", ErrMigrationRolloutProof, item.member.NodeID, err)
		}
		if completion.MemberID != item.member.NodeID || completion.IntentPath != item.request.IntentPath || completion.StopIntentSHA256 != item.intentSHA || completion.SupervisorID != item.request.CallerID {
			return zero, fmt.Errorf("%w: target stop completion differs for member %q", ErrMigrationRolloutProof, item.member.NodeID)
		}
		if completion.AcceptedAt == "" || completion.TargetStateInventorySHA256 == "" || completion.TargetStateStableSHA256 == "" {
			return zero, fmt.Errorf("%w: target stop completion lacks accepted or inventory evidence for member %q", ErrMigrationRolloutProof, item.member.NodeID)
		}
		if _, err := cm.MarshalHashiCorpTargetStopCompletion(completion); err != nil {
			return zero, fmt.Errorf("%w: validate target stop completion for member %q: %v", ErrMigrationRolloutProof, item.member.NodeID, err)
		}
		return MigrationStartedRollbackTargetCompletion{MemberID: item.member.NodeID, Identity: item.member.Incarnation, StopIntentSHA256: item.intentSHA, Completion: completion}, nil
	}
	if s.ParallelComplete {
		for index, item := range stopped {
			if item.supervisor.CompletionDirectory == "" {
				continue
			}
			for prior := 0; prior < index; prior++ {
				other := stopped[prior].supervisor.CompletionDirectory
				if other != "" && pathsOverlapEither(other, item.supervisor.CompletionDirectory) {
					return nil, fmt.Errorf("%w: parallel target completion directories overlap", ErrMigrationRolloutProof)
				}
			}
		}
		completionResults := make([]MigrationStartedRollbackTargetCompletion, len(stopped))
		completionErrors := make([]error, len(stopped))
		jobs := make(chan int)
		workerCount := len(stopped)
		if workerCount > maxParallelHashiCorpTargetStops {
			workerCount = maxParallelHashiCorpTargetStops
		}
		var completionWG sync.WaitGroup
		completionWG.Add(workerCount)
		for worker := 0; worker < workerCount; worker++ {
			go func() {
				defer completionWG.Done()
				for index := range jobs {
					completionResults[index], completionErrors[index] = completeOne(index)
				}
			}()
		}
		for index := range stopped {
			jobs <- index
		}
		close(jobs)
		completionWG.Wait()
		for _, err := range completionErrors {
			if err != nil {
				return nil, err
			}
		}
		completions = completionResults
	} else {
		completions = completions[:0]
		for index := range stopped {
			completion, err := completeOne(index)
			if err != nil {
				return nil, err
			}
			completions = append(completions, completion)
		}
	}
	return completions, nil
}

func validateHashiCorpTargetStopIntentMember(intent cm.HashiCorpTargetStopIntent, manifest cm.HashiCorpTargetManifest, member cm.HashiCorpTargetMember) error {
	if intent.NodeID != member.NodeID || intent.PeerNodeID != member.PeerNodeID || intent.Incarnation != member.Incarnation || intent.TargetMigrationID != manifest.MigrationID || intent.TargetDigest != manifest.TargetDigest || intent.ClusterID != manifest.ClusterID || intent.GroupID != manifest.GroupID || intent.Generation != manifest.Generation || intent.Epoch != manifest.Epoch {
		return fmt.Errorf("%w: target stop intent differs from manifest member %q", ErrMigrationRolloutProof, member.NodeID)
	}
	return nil
}

package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// MigrationOwnerDrainGenerationKey identifies one locally published service
// generation. Callers must derive it from the immutable authority generation
// identity; the registry never invents or expires keys.
type MigrationOwnerDrainGenerationKey string

// MigrationOwnerDrainGenerationConfig supplies the local barrier for one
// generation. Quiesce must return only after its callback has released the
// caller-owned local barrier.
type MigrationOwnerDrainGenerationConfig struct {
	Quiesce func(context.Context, func() error) error
	Proof   func(context.Context) (json.RawMessage, error)
}

// MigrationOwnerDrainRegistryConfig supplies the distributed operation
// callbacks shared by all generations. The registry keeps these callbacks
// outside caller contexts so a canceled RPC cannot abandon a durable Begin or
// End that was already admitted to the registry.
type MigrationOwnerDrainRegistryConfig struct {
	Parent context.Context
	Begin  func(context.Context, string, string) (cm.MigrationAdminResult, error)
	// BeginFence installs the fence at the generation's post-drain cut and
	// begins the token inside the same local barrier. It is required only for
	// generations that have not been fenced yet.
	BeginFence func(context.Context, string, string, cm.MigrationFence, json.RawMessage) (cm.MigrationAdminResult, error)
	End        func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
}

var (
	// ErrMigrationOwnerDrainRegistryClosed means the registry has reached its
	// parent shutdown boundary. Shutdown never claims distributed End.
	ErrMigrationOwnerDrainRegistryClosed = errors.New("migration owner drain registry is closed")
	// ErrMigrationOwnerDrainGenerationActive means another generation is
	// currently active or retiring.
	ErrMigrationOwnerDrainGenerationActive = errors.New("another migration owner drain generation is active")
	// ErrMigrationOwnerDrainGenerationNotFound means the requested generation
	// is not currently registered.
	ErrMigrationOwnerDrainGenerationNotFound = errors.New("migration owner drain generation is not registered")
	// ErrMigrationOwnerDrainOperationNotFound means no exact operation is
	// retained for End.
	ErrMigrationOwnerDrainOperationNotFound = errors.New("migration owner drain operation is not retained")
)

type migrationOwnerDrainRegistryCommandKind uint8

const (
	migrationOwnerDrainRegistryActivate migrationOwnerDrainRegistryCommandKind = iota + 1
	migrationOwnerDrainRegistryBegin
	migrationOwnerDrainRegistryBeginFence
	migrationOwnerDrainRegistryEnd
	migrationOwnerDrainRegistryProof
	migrationOwnerDrainRegistryRetire
	migrationOwnerDrainRegistryWorkerDone
)

type migrationOwnerDrainRegistryCommand struct {
	kind       migrationOwnerDrainRegistryCommandKind
	key        MigrationOwnerDrainGenerationKey
	generation MigrationOwnerDrainGenerationConfig
	migration  string
	token      string
	fence      cm.MigrationFence
	operation  cm.MigrationOperation
	reply      chan migrationOwnerDrainRegistryReply
	worker     *migrationOwnerDrainRegistryWorkerResult
}

type migrationOwnerDrainRegistryReply struct {
	result cm.MigrationAdminResult
	err    error
}

type migrationOwnerDrainRegistryGeneration struct {
	key              MigrationOwnerDrainGenerationKey
	config           MigrationOwnerDrainGenerationConfig
	session          *MigrationOwnerDrainSession
	retiring         bool
	retired          bool
	pending          int
	retireRun        bool
	operationStarted bool
	retireWait       []chan migrationOwnerDrainRegistryReply
}

type migrationOwnerDrainRegistryOperation struct {
	generation *migrationOwnerDrainRegistryGeneration
	session    *MigrationOwnerDrainSession
	operation  cm.MigrationOperation
	begin      cm.MigrationAdminResult
	ending     bool
}

type migrationOwnerDrainRegistryWorkerKind uint8

const (
	migrationOwnerDrainRegistryBeginWorker migrationOwnerDrainRegistryWorkerKind = iota + 1
	migrationOwnerDrainRegistryEndWorker
	migrationOwnerDrainRegistryProofWorker
	migrationOwnerDrainRegistryRetireWorker
)

type migrationOwnerDrainRegistryWorkerResult struct {
	kind       migrationOwnerDrainRegistryWorkerKind
	generation *migrationOwnerDrainRegistryGeneration
	migration  string
	token      string
	operation  cm.MigrationOperation
	result     cm.MigrationAdminResult
	err        error
	reply      chan migrationOwnerDrainRegistryReply
}

// MigrationOwnerDrainRegistry owns generation/session state in one goroutine.
// It has no process mutex, TTL, or synthetic distributed lease.
type MigrationOwnerDrainRegistry struct {
	cancel context.CancelFunc
	cmd    chan migrationOwnerDrainRegistryCommand
	done   chan struct{}
}

// NewMigrationOwnerDrainRegistry starts a channel-owned generation registry.
func NewMigrationOwnerDrainRegistry(cfg MigrationOwnerDrainRegistryConfig) (*MigrationOwnerDrainRegistry, error) {
	if cfg.Parent == nil {
		return nil, fmt.Errorf("%w: registry parent context is nil", ErrMigrationRolloutState)
	}
	if cfg.Begin == nil || cfg.End == nil {
		return nil, fmt.Errorf("%w: registry begin and end callbacks are required", ErrMigrationRolloutState)
	}
	life, cancel := context.WithCancel(cfg.Parent)
	r := &MigrationOwnerDrainRegistry{cancel: cancel, cmd: make(chan migrationOwnerDrainRegistryCommand), done: make(chan struct{})}
	go r.run(life, cfg)
	return r, nil
}

func (r *MigrationOwnerDrainRegistry) run(ctx context.Context, cfg MigrationOwnerDrainRegistryConfig) {
	generations := make(map[MigrationOwnerDrainGenerationKey]*migrationOwnerDrainRegistryGeneration)
	operations := make(map[cm.MigrationOperation]*migrationOwnerDrainRegistryOperation)
	var current *migrationOwnerDrainRegistryGeneration
	defer close(r.done)
	for {
		select {
		case <-ctx.Done():
			for _, generation := range generations {
				_ = generation.session.Close()
			}
			return
		case command := <-r.cmd:
			switch command.kind {
			case migrationOwnerDrainRegistryActivate:
				if command.reply == nil {
					continue
				}
				if command.key == "" || command.generation.Quiesce == nil {
					command.reply <- migrationOwnerDrainRegistryReply{err: fmt.Errorf("%w: generation key and quiesce are required", ErrMigrationRolloutState)}
					continue
				}
				if current != nil {
					if current.key == command.key && !current.retiring {
						command.reply <- migrationOwnerDrainRegistryReply{}
					} else {
						command.reply <- migrationOwnerDrainRegistryReply{err: ErrMigrationOwnerDrainGenerationActive}
					}
					continue
				}
				if existing := generations[command.key]; existing != nil {
					if existing.retired && !generationHasOperation(operations, existing) {
						delete(generations, command.key)
					} else {
						command.reply <- migrationOwnerDrainRegistryReply{err: ErrMigrationOwnerDrainGenerationActive}
						continue
					}
				}
				session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
					Parent:     ctx,
					Quiesce:    command.generation.Quiesce,
					Begin:      cfg.Begin,
					BeginFence: cfg.BeginFence,
					End:        cfg.End,
					Proof:      command.generation.Proof,
				})
				if err != nil {
					command.reply <- migrationOwnerDrainRegistryReply{err: err}
					continue
				}
				generation := &migrationOwnerDrainRegistryGeneration{key: command.key, config: command.generation, session: session}
				generations[command.key] = generation
				current = generation
				command.reply <- migrationOwnerDrainRegistryReply{}
			case migrationOwnerDrainRegistryBegin:
				if current == nil || current.retiring || current.retired {
					command.reply <- migrationOwnerDrainRegistryReply{err: ErrMigrationOwnerDrainGenerationNotFound}
					continue
				}
				current.pending++
				go r.runBegin(ctx, current, command.migration, command.token, command.reply)
			case migrationOwnerDrainRegistryBeginFence:
				if current == nil || current.retiring || current.retired {
					command.reply <- migrationOwnerDrainRegistryReply{err: ErrMigrationOwnerDrainGenerationNotFound}
					continue
				}
				if cfg.BeginFence == nil {
					command.reply <- migrationOwnerDrainRegistryReply{err: fmt.Errorf("%w: owner drain fence begin callback is unavailable", ErrMigrationRolloutState)}
					continue
				}
				current.pending++
				go r.runBeginFence(ctx, current, command.migration, command.token, command.fence, command.reply)
			case migrationOwnerDrainRegistryEnd:
				binding := operations[command.operation]
				if binding == nil {
					mismatch := false
					for _, candidate := range operations {
						if candidate.operation.MigrationID == command.operation.MigrationID {
							mismatch = true
							break
						}
					}
					if mismatch {
						command.reply <- migrationOwnerDrainRegistryReply{err: fmt.Errorf("%w: operation differs from retained operation", ErrMigrationRolloutProof)}
						continue
					}
					command.reply <- migrationOwnerDrainRegistryReply{err: ErrMigrationOwnerDrainOperationNotFound}
					continue
				}
				if binding.ending {
					command.reply <- migrationOwnerDrainRegistryReply{err: errOwnerDrainSessionActive}
					continue
				}
				binding.ending = true
				go r.runEnd(ctx, binding, command.operation, command.reply)
			case migrationOwnerDrainRegistryProof:
				binding := operations[command.operation]
				if binding == nil {
					command.reply <- migrationOwnerDrainRegistryReply{err: ErrMigrationOwnerDrainOperationNotFound}
					continue
				}
				go r.runProof(ctx, binding, command.operation, command.reply)
			case migrationOwnerDrainRegistryRetire:
				generation := generations[command.key]
				if generation == nil {
					command.reply <- migrationOwnerDrainRegistryReply{err: ErrMigrationOwnerDrainGenerationNotFound}
					continue
				}
				if generation.retired {
					command.reply <- migrationOwnerDrainRegistryReply{}
					continue
				}
				if current != generation && !generation.retiring {
					command.reply <- migrationOwnerDrainRegistryReply{err: ErrMigrationOwnerDrainGenerationActive}
					continue
				}
				generation.retiring = true
				generation.retireWait = append(generation.retireWait, command.reply)
				if generation.pending == 0 && !generation.retireRun {
					generation.retireRun = true
					go r.runRetire(ctx, generation)
				}
			case migrationOwnerDrainRegistryWorkerDone:
				if command.worker == nil {
					continue
				}
				r.handleWorkerDone(ctx, &current, generations, operations, command.worker)
			}
		}
	}
}

func (r *MigrationOwnerDrainRegistry) runBegin(ctx context.Context, generation *migrationOwnerDrainRegistryGeneration, migrationID, token string, reply chan migrationOwnerDrainRegistryReply) {
	result, err := generation.session.Begin(ctx, migrationID, token)
	r.sendWorker(ctx, &migrationOwnerDrainRegistryWorkerResult{kind: migrationOwnerDrainRegistryBeginWorker, generation: generation, migration: migrationID, token: token, result: result, err: err, reply: reply})
}

func (r *MigrationOwnerDrainRegistry) runBeginFence(ctx context.Context, generation *migrationOwnerDrainRegistryGeneration, migrationID, token string, fence cm.MigrationFence, reply chan migrationOwnerDrainRegistryReply) {
	result, err := generation.session.BeginFence(ctx, migrationID, token, fence)
	r.sendWorker(ctx, &migrationOwnerDrainRegistryWorkerResult{kind: migrationOwnerDrainRegistryBeginWorker, generation: generation, migration: migrationID, token: token, result: result, err: err, reply: reply})
}

func (r *MigrationOwnerDrainRegistry) runEnd(ctx context.Context, binding *migrationOwnerDrainRegistryOperation, operation cm.MigrationOperation, reply chan migrationOwnerDrainRegistryReply) {
	result, err := binding.session.End(ctx, operation)
	r.sendWorker(ctx, &migrationOwnerDrainRegistryWorkerResult{kind: migrationOwnerDrainRegistryEndWorker, generation: binding.generation, operation: operation, result: result, err: err, reply: reply})
}

func (r *MigrationOwnerDrainRegistry) runProof(ctx context.Context, binding *migrationOwnerDrainRegistryOperation, operation cm.MigrationOperation, reply chan migrationOwnerDrainRegistryReply) {
	evidence, err := binding.session.Proof(ctx, operation)
	result := binding.begin
	result.Quiesced, result.ProofVersion, result.QuiesceEvidence = err == nil, cm.MigrationProofVersion, evidence
	r.sendWorker(ctx, &migrationOwnerDrainRegistryWorkerResult{kind: migrationOwnerDrainRegistryProofWorker, generation: binding.generation, operation: operation, result: result, err: err, reply: reply})
}

func (r *MigrationOwnerDrainRegistry) runRetire(ctx context.Context, generation *migrationOwnerDrainRegistryGeneration) {
	if !generation.operationStarted {
		r.sendWorker(ctx, &migrationOwnerDrainRegistryWorkerResult{kind: migrationOwnerDrainRegistryRetireWorker, generation: generation})
		return
	}
	err := generation.session.Detach(ctx)
	if errors.Is(err, errOwnerDrainSessionClosed) {
		err = nil
	}
	r.sendWorker(ctx, &migrationOwnerDrainRegistryWorkerResult{kind: migrationOwnerDrainRegistryRetireWorker, generation: generation, err: err})
}

func (r *MigrationOwnerDrainRegistry) sendWorker(ctx context.Context, result *migrationOwnerDrainRegistryWorkerResult) {
	select {
	case r.cmd <- migrationOwnerDrainRegistryCommand{kind: migrationOwnerDrainRegistryWorkerDone, worker: result}:
	case <-ctx.Done():
	}
}

func (r *MigrationOwnerDrainRegistry) handleWorkerDone(ctx context.Context, current **migrationOwnerDrainRegistryGeneration, generations map[MigrationOwnerDrainGenerationKey]*migrationOwnerDrainRegistryGeneration, operations map[cm.MigrationOperation]*migrationOwnerDrainRegistryOperation, worker *migrationOwnerDrainRegistryWorkerResult) {
	generation := worker.generation
	switch worker.kind {
	case migrationOwnerDrainRegistryBeginWorker:
		if generation.pending > 0 {
			generation.pending--
		}
		if worker.result.Operation != nil {
			operation := *worker.result.Operation
			if operation.MigrationID == worker.migration && operation.Token == worker.token && (worker.err == nil || cm.ValidateMigrationOperationBeginResult(worker.result, operation) == nil) {
				generation.operationStarted = true
				operations[operation] = &migrationOwnerDrainRegistryOperation{generation: generation, session: generation.session, operation: operation, begin: worker.result}
			}
		}
		worker.reply <- migrationOwnerDrainRegistryReply{result: worker.result, err: worker.err}
		if generation.retiring && generation.pending == 0 && !generation.retireRun {
			generation.retireRun = true
			go r.runRetire(ctx, generation)
		}
	case migrationOwnerDrainRegistryEndWorker:
		binding := operations[worker.operation]
		if worker.err == nil {
			delete(operations, worker.operation)
			if binding != nil && binding.generation.retired {
				_ = binding.session.Close()
			}
		} else if binding != nil {
			binding.ending = false
		}
		worker.reply <- migrationOwnerDrainRegistryReply{result: worker.result, err: worker.err}
	case migrationOwnerDrainRegistryProofWorker:
		worker.reply <- migrationOwnerDrainRegistryReply{result: worker.result, err: worker.err}
	case migrationOwnerDrainRegistryRetireWorker:
		generation.retireRun = false
		if worker.err != nil {
			generation.retiring = false
			for _, reply := range generation.retireWait {
				reply <- migrationOwnerDrainRegistryReply{err: worker.err}
			}
			generation.retireWait = nil
			return
		}
		generation.retired = true
		generation.retiring = false
		if *current == generation {
			*current = nil
		}
		for _, reply := range generation.retireWait {
			reply <- migrationOwnerDrainRegistryReply{}
		}
		generation.retireWait = nil
		if !generationHasOperation(operations, generation) {
			_ = generation.session.Close()
		}
	}
}

func generationHasOperation(operations map[cm.MigrationOperation]*migrationOwnerDrainRegistryOperation, generation *migrationOwnerDrainRegistryGeneration) bool {
	for _, operation := range operations {
		if operation.generation == generation {
			return true
		}
	}
	return false
}

// Activate makes one generation current. Repeating the same active key is
// idempotent; a different current or retiring generation is rejected.
func (r *MigrationOwnerDrainRegistry) Activate(ctx context.Context, key MigrationOwnerDrainGenerationKey, generation MigrationOwnerDrainGenerationConfig) error {
	if r == nil || ctx == nil {
		return fmt.Errorf("%w: registry is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainRegistryReply, 1)
	select {
	case r.cmd <- migrationOwnerDrainRegistryCommand{kind: migrationOwnerDrainRegistryActivate, key: key, generation: generation, reply: reply}:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return ErrMigrationOwnerDrainRegistryClosed
	}
	select {
	case result := <-reply:
		return result.err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return ErrMigrationOwnerDrainRegistryClosed
	}
}

// Begin starts an operation on the current non-retiring generation. The
// worker continues after the caller context is canceled; the exact validated
// operation is retained for a later End.
func (r *MigrationOwnerDrainRegistry) Begin(ctx context.Context, migrationID, token string) (cm.MigrationAdminResult, error) {
	var zero cm.MigrationAdminResult
	if r == nil || ctx == nil {
		return zero, fmt.Errorf("%w: registry is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainRegistryReply, 1)
	select {
	case r.cmd <- migrationOwnerDrainRegistryCommand{kind: migrationOwnerDrainRegistryBegin, migration: migrationID, token: token, reply: reply}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-r.done:
		return zero, ErrMigrationOwnerDrainRegistryClosed
	}
	select {
	case result := <-reply:
		return result.result, result.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-r.done:
		return zero, ErrMigrationOwnerDrainRegistryClosed
	}
}

// BeginWithFence starts a fence+hold session on the current non-retiring
// generation. The worker drains the generation, installs the fence at the
// post-drain cut and begins the exact token before the barrier is released.
func (r *MigrationOwnerDrainRegistry) BeginWithFence(ctx context.Context, migrationID, token string, fence cm.MigrationFence) (cm.MigrationAdminResult, error) {
	var zero cm.MigrationAdminResult
	if r == nil || ctx == nil {
		return zero, fmt.Errorf("%w: registry is nil", ErrMigrationRolloutState)
	}
	if err := cm.ValidateMigrationFenceTemplate(fence); err != nil {
		return zero, err
	}
	if fence.MigrationID != migrationID {
		return zero, fmt.Errorf("%w: owner drain fence migration ID differs", ErrMigrationRolloutProof)
	}
	reply := make(chan migrationOwnerDrainRegistryReply, 1)
	select {
	case r.cmd <- migrationOwnerDrainRegistryCommand{kind: migrationOwnerDrainRegistryBeginFence, migration: migrationID, token: token, fence: fence, reply: reply}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-r.done:
		return zero, ErrMigrationOwnerDrainRegistryClosed
	}
	select {
	case result := <-reply:
		return result.result, result.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-r.done:
		return zero, ErrMigrationOwnerDrainRegistryClosed
	}
}

// End routes an exact retained operation. A failed or caller-canceled End
// remains retained for retry; only a validated success removes the operation.
func (r *MigrationOwnerDrainRegistry) End(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	var zero cm.MigrationAdminResult
	if r == nil || ctx == nil {
		return zero, fmt.Errorf("%w: registry is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainRegistryReply, 1)
	select {
	case r.cmd <- migrationOwnerDrainRegistryCommand{kind: migrationOwnerDrainRegistryEnd, operation: operation, reply: reply}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-r.done:
		return zero, ErrMigrationOwnerDrainRegistryClosed
	}
	select {
	case result := <-reply:
		return result.result, result.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-r.done:
		return zero, ErrMigrationOwnerDrainRegistryClosed
	}
}

// Proof samples owner evidence while the exact retained operation still owns
// its generation barrier. Retired generations may still answer this request
// until End, but no detached session can manufacture evidence.
func (r *MigrationOwnerDrainRegistry) Proof(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	var zero cm.MigrationAdminResult
	if r == nil || ctx == nil {
		return zero, fmt.Errorf("%w: registry is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainRegistryReply, 1)
	select {
	case r.cmd <- migrationOwnerDrainRegistryCommand{kind: migrationOwnerDrainRegistryProof, operation: operation, reply: reply}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-r.done:
		return zero, ErrMigrationOwnerDrainRegistryClosed
	}
	select {
	case result := <-reply:
		return result.result, result.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-r.done:
		return zero, ErrMigrationOwnerDrainRegistryClosed
	}
}

// Retire releases the local barrier for one generation after all in-flight
// Begin workers complete. Any retained operation remains routable to End.
func (r *MigrationOwnerDrainRegistry) Retire(ctx context.Context, key MigrationOwnerDrainGenerationKey) error {
	if r == nil || ctx == nil {
		return fmt.Errorf("%w: registry is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainRegistryReply, 1)
	select {
	case r.cmd <- migrationOwnerDrainRegistryCommand{kind: migrationOwnerDrainRegistryRetire, key: key, reply: reply}:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return ErrMigrationOwnerDrainRegistryClosed
	}
	select {
	case result := <-reply:
		return result.err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return ErrMigrationOwnerDrainRegistryClosed
	}
}

// Close joins all generation sessions at the registry parent boundary. It
// deliberately never calls distributed End for a retained operation.
func (r *MigrationOwnerDrainRegistry) Close() error {
	if r == nil {
		return nil
	}
	r.cancel()
	<-r.done
	return nil
}

package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// MigrationOwnerDrainSession holds one local owner barrier across the
// authenticated Authority operation begin/end pair. The manager is a
// channel-owned state machine: it deliberately has no process mutex or TTL
// and never manufactures a distributed lease. A caller must keep the same
// operation token and fence digest for the complete session.
//
// Begin returns after the Authority hold is durable, while Quiesce remains
// held in the session goroutine. End performs Authority End inside that same
// Quiesce callback and returns only after the barrier has been released.
// Detach releases that local callback for a retiring generation but keeps the
// exact operation session alive so a later End can still clear the distributed
// token.
type MigrationOwnerDrainSession struct {
	cancel context.CancelFunc
	cmd    chan migrationOwnerDrainCommand
	done   chan struct{}
}

type MigrationOwnerDrainSessionConfig struct {
	Parent  context.Context
	Quiesce func(context.Context, func() error) error
	Begin   func(context.Context, string, string) (cm.MigrationAdminResult, error)
	// BeginFence installs the supplied fence identity at the post-drain cut and
	// begins the exact token inside the same held owner barrier. Begin must
	// still be supplied for sessions started from an already installed fence.
	// BeginFence receives the canonical owner evidence sampled earlier in the
	// same held barrier so the service can commit it atomically with the fence
	// and hold. The callback must return that exact durable evidence; an empty
	// evidence argument means the owner did not sample a proof at all.
	BeginFence func(context.Context, string, string, cm.MigrationFence, json.RawMessage) (cm.MigrationAdminResult, error)
	End        func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
	Proof      func(context.Context) (json.RawMessage, error)
}

type migrationOwnerDrainCommand struct {
	kind      migrationOwnerDrainCommandKind
	migration string
	token     string
	operation cm.MigrationOperation
	fence     cm.MigrationFence
	reply     chan migrationOwnerDrainReply
}

type migrationOwnerDrainCommandKind uint8

const (
	migrationOwnerDrainBegin migrationOwnerDrainCommandKind = iota + 1
	migrationOwnerDrainBeginFence
	migrationOwnerDrainEnd
	migrationOwnerDrainProof
	migrationOwnerDrainDetach
	migrationOwnerDrainFinished
)

type migrationOwnerDrainReply struct {
	session  *migrationOwnerDrainActive
	result   cm.MigrationAdminResult
	evidence json.RawMessage
	err      error
}

type migrationOwnerDrainActive struct {
	migration      string
	token          string
	fence          *cm.MigrationFence
	beginReady     chan struct{}
	begin          migrationOwnerDrainReply
	end            chan migrationOwnerDrainRequest
	proof          chan migrationOwnerDrainProofRequest
	finished       chan struct{}
	detach         chan struct{}
	detachedReady  chan struct{}
	detachedResult migrationOwnerDrainReply
	cancelLocal    context.CancelFunc
}

type migrationOwnerDrainRequest struct {
	operation cm.MigrationOperation
	result    chan migrationOwnerDrainReply
}

type migrationOwnerDrainProofRequest struct {
	result chan migrationOwnerDrainReply
}

var (
	errOwnerDrainSessionClosed = errors.New("migration owner drain session is closed")
	errOwnerDrainSessionActive = errors.New("another migration owner drain session is active")
)

// NewMigrationOwnerDrainSession starts a channel-owned session manager. The
// parent context is also the hard shutdown boundary; cancellation releases a
// held Quiesce callback without pretending that Authority End succeeded.
func NewMigrationOwnerDrainSession(cfg MigrationOwnerDrainSessionConfig) (*MigrationOwnerDrainSession, error) {
	if cfg.Parent == nil {
		return nil, fmt.Errorf("%w: owner drain session parent context is nil", ErrMigrationRolloutState)
	}
	if cfg.Quiesce == nil || cfg.Begin == nil || cfg.End == nil {
		return nil, fmt.Errorf("%w: owner drain session requires quiesce, begin and end callbacks", ErrMigrationRolloutState)
	}
	life, cancel := context.WithCancel(cfg.Parent)
	s := &MigrationOwnerDrainSession{cancel: cancel, cmd: make(chan migrationOwnerDrainCommand), done: make(chan struct{})}
	go s.run(life, cfg)
	return s, nil
}

func (s *MigrationOwnerDrainSession) run(ctx context.Context, cfg MigrationOwnerDrainSessionConfig) {
	defer close(s.done)
	var active *migrationOwnerDrainActive
	for {
		select {
		case <-ctx.Done():
			// The session callback observes ctx.Done and releases Quiesce.
			if active != nil {
				// Do not let Close return while a caller-owned callback still
				// owns the local barrier. A callback that ignores cancellation
				// must keep the lifecycle close blocked rather than leaking it.
				<-active.finished
			}
			return
		case command := <-s.cmd:
			// Once the parent is cancelled, do not enqueue new work into an
			// execute goroutine that is leaving. Public replies are buffered, so
			// callers that raced cancellation still receive a terminal error.
			if ctx.Err() != nil {
				switch command.kind {
				case migrationOwnerDrainBegin, migrationOwnerDrainBeginFence, migrationOwnerDrainEnd, migrationOwnerDrainProof, migrationOwnerDrainDetach:
					command.reply <- migrationOwnerDrainReply{err: errOwnerDrainSessionClosed}
				}
				continue
			}
			switch command.kind {
			case migrationOwnerDrainBegin, migrationOwnerDrainBeginFence:
				if active != nil {
					if active.migration != command.migration || active.token != command.token {
						command.reply <- migrationOwnerDrainReply{err: errOwnerDrainSessionActive}
						continue
					}
					if command.kind == migrationOwnerDrainBeginFence && active.fence != nil && !cm.MigrationFenceIdentityEqual(*active.fence, command.fence) {
						command.reply <- migrationOwnerDrainReply{err: fmt.Errorf("%w: owner drain fence identity differs", ErrMigrationRolloutProof)}
						continue
					}
					command.reply <- migrationOwnerDrainReply{session: active}
					continue
				}
				active = &migrationOwnerDrainActive{
					migration: command.migration, token: command.token,
					beginReady:    make(chan struct{}),
					end:           make(chan migrationOwnerDrainRequest, 1),
					proof:         make(chan migrationOwnerDrainProofRequest, 1),
					finished:      make(chan struct{}),
					detach:        make(chan struct{}),
					detachedReady: make(chan struct{}),
				}
				if command.kind == migrationOwnerDrainBeginFence {
					fence := command.fence
					active.fence = &fence
				}
				command.reply <- migrationOwnerDrainReply{session: active}
				go s.execute(ctx, cfg, active)
			case migrationOwnerDrainEnd:
				if active == nil {
					command.reply <- migrationOwnerDrainReply{err: errOwnerDrainSessionClosed}
					continue
				}
				if command.operation.MigrationID != active.migration {
					command.reply <- migrationOwnerDrainReply{err: fmt.Errorf("%w: owner drain migration ID differs", ErrMigrationRolloutProof)}
					continue
				}
				select {
				case active.end <- migrationOwnerDrainRequest{operation: command.operation, result: command.reply}:
				default:
					command.reply <- migrationOwnerDrainReply{err: errOwnerDrainSessionActive}
				}
			case migrationOwnerDrainProof:
				if active == nil {
					command.reply <- migrationOwnerDrainReply{err: errOwnerDrainSessionClosed}
					continue
				}
				select {
				case <-active.beginReady:
					if active.begin.err != nil {
						command.reply <- migrationOwnerDrainReply{err: active.begin.err}
						continue
					}
				default:
					command.reply <- migrationOwnerDrainReply{err: errOwnerDrainSessionActive}
					continue
				}
				if command.operation != activeOperation(active) {
					command.reply <- migrationOwnerDrainReply{err: fmt.Errorf("%w: owner drain operation differs from proof request", ErrMigrationRolloutProof)}
					continue
				}
				select {
				case active.proof <- migrationOwnerDrainProofRequest{result: command.reply}:
				default:
					command.reply <- migrationOwnerDrainReply{err: errOwnerDrainSessionActive}
				}
			case migrationOwnerDrainDetach:
				if active == nil {
					// A generation may retire after its operation has already
					// completed. Detach is idempotent for that terminally inactive
					// session; parent cancellation still takes the closed-session
					// branch above and remains an error.
					command.reply <- migrationOwnerDrainReply{}
					continue
				}
				select {
				case <-active.beginReady:
					if active.begin.err != nil {
						command.reply <- migrationOwnerDrainReply{err: active.begin.err}
						continue
					}
				default:
					command.reply <- migrationOwnerDrainReply{err: errOwnerDrainSessionActive}
					continue
				}
				select {
				case <-active.detach:
					command.reply <- migrationOwnerDrainReply{session: active}
				default:
					close(active.detach)
					if active.cancelLocal != nil {
						active.cancelLocal()
					}
					command.reply <- migrationOwnerDrainReply{session: active}
				}
			case migrationOwnerDrainFinished:
				if active != nil {
					active = nil
				}
			}
		}
	}
}

func (s *MigrationOwnerDrainSession) execute(ctx context.Context, cfg MigrationOwnerDrainSessionConfig, active *migrationOwnerDrainActive) {
	var completed *migrationOwnerDrainReply
	var completedReply chan migrationOwnerDrainReply
	var qerr error
	var detachedReady bool
	localCtx, cancelLocal := context.WithCancel(ctx)
	active.cancelLocal = cancelLocal
	defer func() {
		cancelLocal()
		// On the normal path, synchronously clear the manager's active session
		// before the execute goroutine exits. This closes the window in which a
		// second End could be queued after the callback stopped consuming it.
		select {
		case s.cmd <- migrationOwnerDrainCommand{kind: migrationOwnerDrainFinished}:
		case <-ctx.Done():
		}
		// A Quiesce implementation may refuse entry without invoking the
		// callback. Publish that result so Begin cannot wait forever on the
		// callback-scoped readiness channel, and reject any End requests that
		// arrived while the session was leaving.
		for {
			select {
			case request := <-active.end:
				request.result <- migrationOwnerDrainReply{err: errOwnerDrainSessionClosed}
			case request := <-active.proof:
				request.result <- migrationOwnerDrainReply{err: errOwnerDrainSessionClosed}
			default:
				goto drained
			}
		}
	drained:
		if !detachedReady {
			select {
			case <-active.detach:
				active.detachedResult = migrationOwnerDrainReply{err: errOwnerDrainSessionClosed}
				close(active.detachedReady)
			default:
			}
		}
		close(active.finished)
		if completed != nil && completedReply != nil {
			if qerr != nil {
				completedReply <- migrationOwnerDrainReply{result: completed.result, err: fmt.Errorf("%w: owner drain quiesce release: %v", ErrMigrationRolloutState, qerr)}
			} else {
				completedReply <- *completed
			}
		}
	}()
	beginReady := false
	publishBegin := func(reply migrationOwnerDrainReply) {
		active.begin = reply
		close(active.beginReady)
		beginReady = true
	}
	qerr = cfg.Quiesce(cm.WithMigrationFenceRead(localCtx, active.migration), func() error {
		// Capture callback-scoped drain evidence before creating the durable
		// token. The same barrier is held, so a failure here cannot strand an
		// operation that no later step can prove.
		var evidence json.RawMessage
		if cfg.Proof != nil {
			captured, proofErr := cfg.Proof(ctx)
			if proofErr != nil {
				publishBegin(migrationOwnerDrainReply{err: fmt.Errorf("%w: owner drain proof before begin: %v", ErrMigrationRolloutProof, proofErr)})
				return proofErr
			}
			normalized, canonicalErr := canonicalMigrationOwnerEvidence(captured)
			if canonicalErr != nil {
				publishBegin(migrationOwnerDrainReply{err: canonicalErr})
				return canonicalErr
			}
			evidence = normalized
		}
		var result cm.MigrationAdminResult
		var err error
		if active.fence != nil {
			if cfg.BeginFence == nil {
				err = fmt.Errorf("%w: owner drain fence begin callback is unavailable", ErrMigrationRolloutState)
			} else {
				result, err = cfg.BeginFence(ctx, active.migration, active.token, *active.fence, evidence)
			}
		} else {
			result, err = cfg.Begin(ctx, active.migration, active.token)
		}
		if err != nil {
			publishBegin(migrationOwnerDrainReply{result: result, err: err})
			return err
		}
		if result.Operation == nil {
			err = fmt.Errorf("%w: owner drain begin response lacks operation", ErrMigrationRolloutProof)
			publishBegin(migrationOwnerDrainReply{result: result, err: err})
			return err
		}
		if active.fence != nil && (result.Fence == nil || !cm.MigrationFenceIdentityEqual(*result.Fence, *active.fence)) {
			err = fmt.Errorf("%w: owner drain begin response carries a different fence identity", ErrMigrationRolloutProof)
			publishBegin(migrationOwnerDrainReply{result: result, err: err})
			return err
		}
		operation := *result.Operation
		if operation.MigrationID != active.migration || operation.Token != active.token {
			err = fmt.Errorf("%w: owner drain begin response differs from request", ErrMigrationRolloutProof)
			publishBegin(migrationOwnerDrainReply{result: result, err: err})
			return err
		}
		if err = cm.ValidateMigrationOperationBeginResult(result, operation); err != nil {
			publishBegin(migrationOwnerDrainReply{result: result, err: fmt.Errorf("%w: validate owner drain begin response: %v", ErrMigrationRolloutProof, err)})
			return err
		}
		if len(evidence) != 0 {
			if active.fence != nil {
				// The evidence committed with the fence hold is authoritative. A
				// later retry may sample different bytes; it must return the proof
				// captured in the original drain barrier, never a replacement.
				if len(result.QuiesceEvidence) == 0 {
					err = fmt.Errorf("%w: fence begin response did not retain the owner evidence", ErrMigrationRolloutProof)
					publishBegin(migrationOwnerDrainReply{result: result, err: err})
					return err
				}
				result.Quiesced, result.ProofVersion = true, cm.MigrationProofVersion
			} else {
				// Legacy Begin on an already-installed fence has no atomic
				// evidence field; retain the original in-barrier proof behavior
				// instead of claiming durability this path cannot provide.
				result.Quiesced, result.ProofVersion, result.QuiesceEvidence = true, cm.MigrationProofVersion, evidence
			}
		}
		publishBegin(migrationOwnerDrainReply{result: result})
		for {
			select {
			case request := <-active.end:
				if request.operation != operation {
					request.result <- migrationOwnerDrainReply{err: fmt.Errorf("%w: owner drain operation differs from begin", ErrMigrationRolloutProof)}
					continue
				}
				endResult, endErr := cfg.End(ctx, operation)
				if endErr == nil {
					if validateErr := cm.ValidateMigrationOperationEndResult(endResult, operation); validateErr != nil {
						endErr = fmt.Errorf("%w: validate owner drain end response: %v", ErrMigrationRolloutProof, validateErr)
					}
				}
				if endErr == nil {
					completed = &migrationOwnerDrainReply{result: endResult}
					completedReply = request.result
					return nil
				}
				request.result <- migrationOwnerDrainReply{result: endResult, err: endErr}
			case request := <-active.proof:
				if cfg.Proof == nil {
					request.result <- migrationOwnerDrainReply{err: fmt.Errorf("%w: owner proof callback is unavailable", ErrMigrationRolloutProof)}
					continue
				}
				evidence, proofErr := cfg.Proof(ctx)
				if proofErr == nil {
					evidence, proofErr = canonicalMigrationOwnerEvidence(evidence)
				}
				request.result <- migrationOwnerDrainReply{evidence: evidence, err: proofErr}
			case <-localCtx.Done():
				return localCtx.Err()
			}
		}
	})
	if !beginReady {
		if qerr == nil {
			qerr = fmt.Errorf("%w: owner drain quiesce callback was not invoked", ErrMigrationRolloutState)
		}
		publishBegin(migrationOwnerDrainReply{err: qerr})
		return
	}
	if completed == nil && completedReply == nil && active.begin.result.Operation != nil && active.begin.err == nil {
		select {
		case <-active.detach:
			// Quiesce has returned, so the caller-owned local barrier is no
			// longer held. Keep the exact operation alive for a later End.
			active.detachedResult = migrationOwnerDrainReply{}
			close(active.detachedReady)
			detachedReady = true
			qerr = nil
			operation := *active.begin.result.Operation
			for {
				select {
				case request := <-active.end:
					if request.operation != operation {
						request.result <- migrationOwnerDrainReply{err: fmt.Errorf("%w: owner drain operation differs from begin", ErrMigrationRolloutProof)}
						continue
					}
					endResult, endErr := cfg.End(ctx, operation)
					if endErr == nil {
						if validateErr := cm.ValidateMigrationOperationEndResult(endResult, operation); validateErr != nil {
							endErr = fmt.Errorf("%w: validate owner drain end response: %v", ErrMigrationRolloutProof, validateErr)
						}
					}
					if endErr == nil {
						completed = &migrationOwnerDrainReply{result: endResult}
						completedReply = request.result
						return
					}
					request.result <- migrationOwnerDrainReply{result: endResult, err: endErr}
				case request := <-active.proof:
					request.result <- migrationOwnerDrainReply{err: fmt.Errorf("%w: owner proof requires an active quiesce barrier", ErrMigrationRolloutProof)}
				case <-ctx.Done():
					return
				}
			}
		default:
		}
	}
}

// Begin installs one session or joins an exact retry of the same migration
// and token. It returns only after the durable Authority Begin response has
// been validated; the local Quiesce callback remains held afterward.
func (s *MigrationOwnerDrainSession) Begin(ctx context.Context, migrationID, token string) (cm.MigrationAdminResult, error) {
	var zero cm.MigrationAdminResult
	if s == nil || ctx == nil {
		return zero, fmt.Errorf("%w: owner drain session is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainReply, 1)
	select {
	case s.cmd <- migrationOwnerDrainCommand{kind: migrationOwnerDrainBegin, migration: migrationID, token: token, reply: reply}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-s.done:
		return zero, errOwnerDrainSessionClosed
	}
	created := <-reply
	if created.err != nil {
		return zero, created.err
	}
	select {
	case <-created.session.beginReady:
		return created.session.begin.result, created.session.begin.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-s.done:
		return zero, errOwnerDrainSessionClosed
	}
}

// BeginFence installs one operation session that drains and flushes the local
// service, installs the supplied target-owned fence identity at the post-drain
// cut, and begins the exact token before the barrier is released. It is the
// only entry point for a target that is not fenced yet; Begin remains for an
// already installed fence. An exact retry joins the same session.
func (s *MigrationOwnerDrainSession) BeginFence(ctx context.Context, migrationID, token string, fence cm.MigrationFence) (cm.MigrationAdminResult, error) {
	var zero cm.MigrationAdminResult
	if s == nil || ctx == nil {
		return zero, fmt.Errorf("%w: owner drain session is nil", ErrMigrationRolloutState)
	}
	if err := cm.ValidateMigrationFenceTemplate(fence); err != nil {
		return zero, err
	}
	if fence.MigrationID != migrationID {
		return zero, fmt.Errorf("%w: owner drain fence migration ID differs", ErrMigrationRolloutProof)
	}
	reply := make(chan migrationOwnerDrainReply, 1)
	select {
	case s.cmd <- migrationOwnerDrainCommand{kind: migrationOwnerDrainBeginFence, migration: migrationID, token: token, fence: fence, reply: reply}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-s.done:
		return zero, errOwnerDrainSessionClosed
	}
	created := <-reply
	if created.err != nil {
		return zero, created.err
	}
	select {
	case <-created.session.beginReady:
		return created.session.begin.result, created.session.begin.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-s.done:
		return zero, errOwnerDrainSessionClosed
	}
}

// End sends the exact operation to the held session and waits until the End
// callback succeeds and the local Quiesce callback has returned.
func (s *MigrationOwnerDrainSession) End(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	var zero cm.MigrationAdminResult
	if s == nil || ctx == nil {
		return zero, fmt.Errorf("%w: owner drain session is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainReply, 1)
	select {
	case s.cmd <- migrationOwnerDrainCommand{kind: migrationOwnerDrainEnd, operation: operation, reply: reply}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-s.done:
		return zero, errOwnerDrainSessionClosed
	}
	select {
	case result := <-reply:
		if result.err != nil {
			return result.result, result.err
		}
		return result.result, nil
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-s.done:
		return zero, errOwnerDrainSessionClosed
	}
}

// Proof returns callback-scoped owner evidence for the exact active operation.
// It fails closed once the local barrier has been detached or released.
func (s *MigrationOwnerDrainSession) Proof(ctx context.Context, operation cm.MigrationOperation) (json.RawMessage, error) {
	if s == nil || ctx == nil {
		return nil, fmt.Errorf("%w: owner drain session is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainReply, 1)
	select {
	case s.cmd <- migrationOwnerDrainCommand{kind: migrationOwnerDrainProof, operation: operation, reply: reply}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.done:
		return nil, errOwnerDrainSessionClosed
	}
	select {
	case result := <-reply:
		if result.err != nil {
			return nil, result.err
		}
		return result.evidence, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.done:
		return nil, errOwnerDrainSessionClosed
	}
}

// Detach releases the local Quiesce barrier while retaining the authenticated
// operation session for a later End. It is intended for generation retirement:
// the owner can close its local Files service without dropping the durable
// Authority token. Detach never claims distributed End; callers must still
// invoke End with the exact operation, and Close remains a terminal boundary.
func (s *MigrationOwnerDrainSession) Detach(ctx context.Context) error {
	if s == nil || ctx == nil {
		return fmt.Errorf("%w: owner drain session is nil", ErrMigrationRolloutState)
	}
	reply := make(chan migrationOwnerDrainReply, 1)
	select {
	case s.cmd <- migrationOwnerDrainCommand{kind: migrationOwnerDrainDetach, reply: reply}:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return errOwnerDrainSessionClosed
	}
	created := <-reply
	if created.err != nil {
		return created.err
	}
	if created.session == nil {
		return nil
	}
	select {
	case <-created.session.detachedReady:
		return created.session.detachedResult.err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return errOwnerDrainSessionClosed
	}
}

// Close cancels the session and joins its state machine. It is a lifecycle
// boundary, not a distributed End; callers must not treat it as proof that
// the Authority operation was released.
func (s *MigrationOwnerDrainSession) Close() error {
	if s == nil {
		return nil
	}
	s.cancel()
	<-s.done
	return nil
}

func activeOperation(active *migrationOwnerDrainActive) cm.MigrationOperation {
	if active == nil || active.begin.result.Operation == nil {
		return cm.MigrationOperation{}
	}
	return *active.begin.result.Operation
}

package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

const (
	metadataChangeLimit = 128
	metadataChangeWait  = 250 * time.Millisecond
	metadataChangeTick  = 25 * time.Millisecond
	metadataFeedLease   = time.Second
)

type metadataChangeReply struct {
	NamespaceID string          `json:"namespace_id,omitempty"`
	VolumeID    string          `json:"volume_id"`
	Instance    string          `json:"instance"`
	Epoch       string          `json:"epoch,omitempty"`
	Page        meta.ChangePage `json:"page"`
}

// handleMetadataChanges owns one bounded long poll per authenticated session.
// Each delivered sample reacquires authorization/admission/authority; all
// guards and the session mutex are released before waiting. RAM-only hints
// avoid quorum reads on timer ticks. Publishers never wait for readers.
func (s *Server) handleMetadataChanges(ctx context.Context, p cluster.Principal, raw json.RawMessage) (any, error) {
	q, err := decodeRequest(raw)
	if err != nil {
		return failure(syscall.EINVAL), nil
	}
	key := p.NamespaceID + "\x00" + q.Session
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if _, exists := s.metadataWatchers[key]; exists || len(s.metadataWatchers) >= 64 {
		s.mu.Unlock()
		return failure(syscall.EAGAIN), nil
	}
	s.metadataWatchers[key] = struct{}{}
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.metadataWatchers, key); s.mu.Unlock() }()
	var target *Server
	r, err := s.metadataChangesOnce(ctx, p, q, &target)
	if err != nil || r.Errno != 0 || r.Changes == nil || r.Changes.Page.Reset || len(r.Changes.Page.Batches) != 0 {
		return r, err
	}
	deadline := time.NewTimer(metadataChangeWait)
	defer deadline.Stop()
	tick := time.NewTicker(metadataChangeTick)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return failure(ctx.Err()), nil
		case <-s.ctx.Done():
			return failure(syscall.ESHUTDOWN), nil
		case <-deadline.C:
			// The final reply is checked under fresh guards, never a pre-wait sample.
			return s.metadataChangesOnce(ctx, p, q, nil)
		case <-tick.C:
			// Peek only within the previously authorized target. This private
			// RAM hint cannot authorize a reply and avoids a quorum read on
			// every timer tick. Recheck all guards before delivering anything.
			if target.metadataChangesPending(ctx, q.ChangesAfter) {
				return s.metadataChangesOnce(ctx, p, q, nil)
			}
		}
	}
}

func (s *Server) metadataChangesPending(ctx context.Context, after meta.ChangeCursor) bool {
	// This is a RAM-only hint, but the metadata read itself can block. Keep the
	// namespace state lock out of that read: the next reply revalidates closed,
	// session, epoch and authority before delivering anything.
	s.mu.Lock()
	unavailable := s.closed || s.ctx.Err() != nil || ctx.Err() != nil || s.cfg.ReadMetadataChanges == nil
	s.mu.Unlock()
	if unavailable {
		return true
	}
	page, err := s.cfg.ReadMetadataChanges(ctx, after, metadataChangeLimit)
	return err != nil || page.Reset || len(page.Batches) != 0
}

func (s *Server) metadataChangesOnce(ctx context.Context, p cluster.Principal, q request, target **Server) (reply, error) {
	if err := ctx.Err(); err != nil {
		return failure(err), nil
	}
	if s.cfg.BeginPrincipal != nil {
		release, err := s.cfg.BeginPrincipal(ctx, p)
		if err != nil {
			return reply{}, err
		}
		defer release()
	}
	if s.cfg.AuthorizePrincipal != nil {
		if err := s.cfg.AuthorizePrincipal(ctx, p); err != nil {
			return reply{}, err
		}
	}
	if p.NamespaceID != s.cfg.NamespaceID {
		resolved := s.namespace(p.NamespaceID)
		if resolved == nil && s.cfg.ResolveNamespace != nil {
			var err error
			resolved, err = s.cfg.ResolveNamespace(ctx, p.NamespaceID)
			if err != nil {
				return reply{}, err
			}
		}
		if resolved == nil {
			return reply{}, cluster.Error(cluster.CodePermissionDenied, "namespace unavailable")
		}
		return resolved.metadataChangesOnce(ctx, p, q, target)
	}
	if !hasRole(p, "client") && !hasRole(p, "reader") {
		return reply{}, cluster.Error(cluster.CodePermissionDenied, "volume access required")
	}
	if s.cfg.Admission != nil {
		release, err := s.cfg.Admission.Acquire(ctx, p.NamespaceID)
		if err != nil {
			return reply{}, err
		}
		defer release()
	}
	if s.cfg.Gate != nil {
		// Keep quorum admission outside the state lock; ownership and shutdown
		// are checked again after the gate returns.
		s.mu.Lock()
		if s.closed || s.ctx.Err() != nil {
			s.mu.Unlock()
			return failure(syscall.ESHUTDOWN), nil
		}
		s.mu.Unlock()
		if err := s.cfg.Gate(ctx); err != nil {
			return failure(err), nil
		}
	}
	// Admit the long poll under the state lock, then run the change-journal
	// read without it: a slow local metadata read must not stop namespace
	// admissions. The session identity and admission epoch are revalidated
	// after the read before any page is delivered.
	s.mu.Lock()
	if s.closed || s.ctx.Err() != nil {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if v, ok := s.sessions[q.Session]; ok && v.principal != p.ID {
		s.mu.Unlock()
		return failure(syscall.EACCES), nil
	} else if ok && v.closing {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	if _, ok := s.sessions[q.Session]; !ok && len(s.sessions) >= s.cfg.MaxHandles {
		s.mu.Unlock()
		return failure(syscall.EMFILE), nil
	}
	s.touchSession(q.Session, p.ID)
	var admittedEpoch *sessionEpoch
	if v, ok := s.sessions[q.Session]; ok {
		admittedEpoch = v.epoch
	}
	read := s.cfg.ReadMetadataChanges
	s.mu.Unlock()
	if read == nil {
		return failure(syscall.ENOTSUP), nil
	}
	page, err := read(ctx, q.ChangesAfter, metadataChangeLimit)
	if err != nil {
		return failure(err), nil
	}
	s.mu.Lock()
	if s.closed || s.ctx.Err() != nil {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	current, ok := s.sessions[q.Session]
	if !ok || current.principal != p.ID || current.closing || current.epoch != admittedEpoch {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	epoch := ""
	if s.cfg.MetadataCacheEpoch != nil {
		epoch = s.cfg.MetadataCacheEpoch()
	}
	if target != nil {
		*target = s
	}
	s.mu.Unlock()
	return reply{Changes: &metadataChangeReply{NamespaceID: s.cfg.NamespaceID, VolumeID: s.cfg.FileSystem.VolumeID(), Instance: s.metadataInstance, Epoch: epoch, Page: page}}, nil
}

// validateChangePage rejects partial, reordered or mismatched streams before
// they can authorize a cache hit. Reset is an invalidation, never a snapshot.
func validateChangePage(after meta.ChangeCursor, p meta.ChangePage) error {
	if p.Head.Incarnation == ([16]byte{}) || p.Next.Incarnation != p.Head.Incarnation || p.Next.Generation != p.Head.Generation || p.Next.Sequence > p.Head.Sequence || len(p.Batches) > metadataChangeLimit {
		return errors.New("invalid metadata change cursor")
	}
	if p.Reset {
		if len(p.Batches) != 0 || p.Next != p.Head {
			return errors.New("invalid metadata change reset")
		}
		return nil
	}
	if after.Incarnation != p.Head.Incarnation || after.Generation != p.Head.Generation || after.Sequence > p.Head.Sequence {
		return errors.New("metadata change stream changed without reset")
	}
	cursor := after
	for _, b := range p.Batches {
		if cursor.Sequence == ^uint64(0) || b.Cursor.Incarnation != cursor.Incarnation || b.Cursor.Generation != cursor.Generation || b.Cursor.Sequence != cursor.Sequence+1 || len(b.Inodes) > 4 || len(b.Dentries) > 2 {
			return errors.New("metadata change sequence gap")
		}
		for _, d := range b.Dentries {
			if len(d.Name) > meta.MaxChangeNameBytes {
				return errors.New("oversized metadata change name")
			}
		}
		cursor = b.Cursor
	}
	if cursor != p.Next {
		return errors.New("metadata change next mismatch")
	}
	return nil
}

func (c *Client) readMetadataChanges(ctx context.Context, after meta.ChangeCursor) (meta.ChangeCursor, error) {
	r, generation, err := c.callGeneration(ctx, "metadata.changes", request{ChangesAfter: after})
	if err != nil {
		c.metadataCache.offline()
		return meta.ChangeCursor{}, err
	}
	changes := r.Changes
	if changes == nil || changes.NamespaceID != c.info.NamespaceID || changes.VolumeID != c.info.VolumeID || changes.Instance == "" || len(changes.Instance) > 128 || len(changes.Epoch) > 512 {
		c.metadataCache.offline()
		return meta.ChangeCursor{}, errors.New("metadata invalidation identity mismatch")
	}
	if err := validateChangePage(after, changes.Page); err != nil {
		c.metadataCache.offline()
		return meta.ChangeCursor{}, err
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	if generation != c.generation || c.ctx.Err() != nil {
		c.metadataCache.offline()
		return meta.ChangeCursor{}, syscall.ESTALE
	}
	c.metadataCache.applyChanges(generation, *changes, time.Now())
	return changes.Page.Next, nil
}

func (c *Client) startMetadataChanges(ctx context.Context) error {
	cursor, err := c.readMetadataChanges(ctx, meta.ChangeCursor{})
	if err != nil {
		return fmt.Errorf("initialize metadata invalidation: %w", err)
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for c.ctx.Err() == nil {
			ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
			next, err := c.readMetadataChanges(ctx, cursor)
			cancel()
			if err == nil {
				cursor = next
				continue
			}
			cursor = meta.ChangeCursor{}
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-c.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
	return nil
}

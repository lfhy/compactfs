package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const DeleteConditionHeader = "X-Compactfs-Delete-Condition"
const maxInventoryBytes = 1 << 20

var ErrProtected = errors.New("data object is protected or GC mark expired")
var inventoryObjects = []byte("objects-v1")
var inventoryMarks = []byte("gc-v1")

type ObjectInfo struct {
	Descriptor     Descriptor `json:"descriptor"`
	DurableAt      time.Time  `json:"durable_at"`
	ProtectedUntil time.Time  `json:"protected_until"`
}
type InventoryRequest struct {
	Epoch  string    `json:"epoch"`
	Before time.Time `json:"before"`
	Cursor string    `json:"cursor,omitempty"`
	Limit  int       `json:"limit"`
}
type InventoryPage struct {
	Epoch   string       `json:"epoch"`
	Before  time.Time    `json:"before"`
	Next    string       `json:"next,omitempty"`
	Objects []ObjectInfo `json:"objects"`
}
type DeleteCondition struct {
	Epoch  string    `json:"epoch"`
	Before time.Time `json:"before"`
}
type gcMark struct {
	DeleteCondition
	Expires time.Time `json:"expires"`
}

// Close releases the optional catalog. The listener owner must first stop and
// join its HTTP handlers; Server never closes the borrowed object backend.
func (s *Server) Close() error {
	if s.inventory == nil {
		return nil
	}
	var closeErr error
	if s.inventoryBatcher != nil {
		closeErr = s.inventoryBatcher.close()
		s.inventoryBatcher = nil
	}
	db := s.inventory
	s.inventory = nil
	return errors.Join(closeErr, db.Close())
}
func (s *Server) lockObject(ctx context.Context, id string) (func(), error) {
	slot := s.objectLocks[xxh3.HashString(id)%uint64(len(s.objectLocks))]
	select {
	case slot <- struct{}{}:
		return func() { <-slot }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (s *Server) openInventory() error {
	if s.cfg.MaintenancePath == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(s.cfg.MaintenancePath), 0700); err != nil {
		return err
	}
	db, err := bolt.Open(s.cfg.MaintenancePath, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return err
	}
	s.inventory = db
	err = db.Update(func(tx *bolt.Tx) error {
		marks, err := tx.CreateBucketIfNotExists(inventoryMarks)
		if err != nil {
			return err
		}
		identity := s.cfg.NodeID + "\x00" + s.cfg.StorageIncarnation
		if old := marks.Get([]byte("identity")); len(old) != 0 && string(old) != identity {
			return errors.New("inventory belongs to another storage incarnation")
		}
		if err := marks.Put([]byte("identity"), []byte(identity)); err != nil {
			return err
		}
		_, err = tx.CreateBucketIfNotExists(inventoryObjects)
		return err
	})
	if err == nil {
		err = utils.SyncDir(filepath.Dir(s.cfg.MaintenancePath))
	}
	if err == nil {
		err = s.importLocalInventory(context.Background())
	}
	if err != nil {
		_ = db.Close()
		s.inventory = nil
	}
	return err
}

// Local descriptors are a flat directory. ReadDir(n) avoids allocating a list
// proportional to volume size when upgrading an existing Data disk. Other
// backends record every newly published object, and may populate old entries
// using RegisterObject after an application-specific bounded inventory scan.
func (s *Server) importLocalInventory(ctx context.Context) error {
	local, ok := s.cfg.Backend.(*backend.Local)
	if !ok {
		return nil
	}
	directory, err := os.Open(filepath.Join(local.Root, "clusterdata", "v1", "descriptors"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer directory.Close()
	for {
		entries, readErr := directory.ReadDir(128)
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
				continue
			}
			id := strings.TrimSuffix(entry.Name(), ".json")
			d, err := s.loadDescriptor(ctx, id)
			if err != nil {
				return err
			}
			info, err := s.cfg.Backend.Stat(ctx, ObjectKey(d))
			if errors.Is(err, backend.ErrNotFound) {
				// Descriptor-first publication and partial deletions leave exact
				// intents which are collectible even when the payload is absent.
				info, err = s.cfg.Backend.Stat(ctx, descriptorKey(id))
				if err == nil {
					info.Size = d.EncodedSize
				}
			}
			if err != nil || info.Size != d.EncodedSize {
				return errors.Join(err, ErrIntegrity)
			}
			if _, err := s.recordInventory(ctx, d, info.ModTime.UTC(), false); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

// RegisterObject imports an exact preexisting immutable representation into
// the maintenance catalog. The caller must hold exclusive initialization; the
// object is protected for a fresh lease and is never immediately collectible.
func (s *Server) RegisterObject(ctx context.Context, d Descriptor, durableAt time.Time) error {
	if s.inventory == nil || d.Validate(s.cfg.MaxObjectBytes) != nil {
		return ErrInvalid
	}
	buf := acquireTransferBuffer()
	defer releaseTransferBuffer(buf)
	if err := s.verifyExisting(ctx, d, buf); err != nil {
		return err
	}
	_, err := s.recordInventory(ctx, d, durableAt, false)
	return err
}
func (s *Server) recordInventory(ctx context.Context, d Descriptor, durableAt time.Time, renew bool) (time.Time, error) {
	if s.inventory == nil {
		return time.Time{}, nil
	}
	if s.inventoryBatcher != nil {
		return s.inventoryBatcher.submit(ctx, d, durableAt, renew)
	}
	return s.recordInventoryDirect(ctx, d, durableAt, renew)
}

func (s *Server) recordInventoryDirect(ctx context.Context, d Descriptor, durableAt time.Time, renew bool) (time.Time, error) {
	if s.inventory == nil {
		return time.Time{}, nil
	}
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	var protectedUntil time.Time
	err := s.inventory.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(inventoryObjects)
		info := ObjectInfo{Descriptor: d, DurableAt: durableAt, ProtectedUntil: time.Now().UTC().Add(s.cfg.ProtectionTTL)}
		if old := bucket.Get([]byte(d.ObjectID)); old != nil {
			var existing ObjectInfo
			if json.Unmarshal(old, &existing) != nil || existing.Descriptor != d {
				return ErrIntegrity
			}
			if !renew {
				protectedUntil = existing.ProtectedUntil
				return nil
			}
			info.DurableAt = existing.DurableAt
		}
		if info.DurableAt.IsZero() {
			info.DurableAt = time.Now().UTC()
		}
		protectedUntil = info.ProtectedUntil
		b, _ := json.Marshal(info)
		return bucket.Put([]byte(d.ObjectID), b)
	})
	return protectedUntil, err
}

func (s *Server) serveManagement(w http.ResponseWriter, r *http.Request) bool {
	isInventory := r.URL.Path == "/v1/data/inventory"
	isStat := strings.HasPrefix(r.URL.Path, "/v1/data/") && strings.HasSuffix(r.URL.Path, "/stat")
	if !isInventory && !isStat && !(r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/data/")) {
		return false
	}
	if s.inventory == nil || s.cfg.SignResponse == nil {
		http.Error(w, "data maintenance unavailable", http.StatusNotImplemented)
		return true
	}
	tr, err := RequestTransfer(r)
	if err != nil || tr.NodeID != s.cfg.NodeID || tr.StorageIncarnation != s.cfg.StorageIncarnation || tr.Descriptor.Validate(s.cfg.MaxObjectBytes) != nil || r.URL.RawQuery != "" {
		writeError(w, ErrInvalid)
		return true
	}
	op := Delete
	if isInventory {
		op = Inventory
	} else if isStat {
		op = Stat
	}
	if err := s.managementAdmission(r, op, tr); err != nil {
		http.Error(w, "maintenance authorization failed", http.StatusForbidden)
		return true
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		writeError(w, ErrBusy)
		return true
	}
	var result any
	if isInventory {
		if r.Method != http.MethodPost {
			err = ErrInvalid
		} else {
			var request InventoryRequest
			body, readErr := io.ReadAll(io.LimitReader(r.Body, maxMetadataBytes+1))
			if readErr != nil || len(body) > maxMetadataBytes || json.Unmarshal(body, &request) != nil || chunk.Hash(body) != tr.Descriptor.RawHash || int64(len(body)) != tr.Descriptor.RawSize {
				err = ErrInvalid
			} else {
				result, err = s.inventoryPage(r.Context(), request)
			}
		}
	} else {
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/data/"), "/stat")
		if id != tr.Descriptor.ObjectID || isStat && r.Method != http.MethodGet {
			err = ErrInvalid
		} else {
			unlock, lockErr := s.lockObject(r.Context(), id)
			if lockErr != nil {
				err = lockErr
			} else {
				defer unlock()
				if err = s.managementAdmission(r, op, tr); err == nil {
					if isStat {
						result, err = s.statObject(r.Context(), tr.Descriptor)
					} else {
						var condition DeleteCondition
						if decodeHeader(r.Header.Get(DeleteConditionHeader), &condition) != nil || tr.UploadID != condition.Epoch || tr.AttemptID != conditionHash(condition) {
							err = ErrInvalid
						} else {
							// ServeHTTP owns the guard before taking this object lock.
							// Recursively taking it can deadlock behind a queued update.
							err = s.deleteObject(r.Context(), tr.Descriptor, condition, func() error { return s.managementAdmission(r, op, tr) })
							result = struct {
								Deleted bool `json:"deleted"`
							}{err == nil}
						}
					}
				}
			}
		}
	}
	if err != nil {
		if errors.Is(err, ErrProtected) {
			http.Error(w, "object protected or stale mark", http.StatusConflict)
		} else {
			writeError(w, err)
		}
		return true
	}
	b, err := json.Marshal(result)
	if err != nil || len(b) > maxInventoryBytes {
		writeError(w, ErrIntegrity)
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", fmt.Sprint(len(b)))
	w.Header().Set(DescriptorHeader, chunk.Hash(b))
	w.Header().Set(NodeHeader, s.cfg.NodeID)
	w.Header().Set(StorageHeader, s.cfg.StorageIncarnation)
	if err := s.cfg.SignResponse(r, op, tr, w.Header()); err != nil {
		writeError(w, err)
		return true
	}
	_, _ = w.Write(b)
	return true
}
func (s *Server) managementAdmission(r *http.Request, op Operation, tr Transfer) error {
	if s.cfg.Gate != nil {
		if err := s.cfg.Gate(r.Context()); err != nil {
			return err
		}
	}
	return s.cfg.Authorize(r, op, tr)
}
func validMark(condition DeleteCondition, minimumAge time.Duration) bool {
	return condition.Epoch != "" && len(condition.Epoch) <= 128 && !condition.Before.IsZero() && !condition.Before.After(time.Now().Add(-minimumAge))
}
func conditionHash(condition DeleteCondition) string {
	b, _ := json.Marshal(condition)
	return chunk.Hash(b)
}
func (s *Server) inventoryPage(ctx context.Context, request InventoryRequest) (InventoryPage, error) {
	page := InventoryPage{Epoch: request.Epoch, Before: request.Before, Objects: []ObjectInfo{}}
	condition := DeleteCondition{request.Epoch, request.Before}
	if !validMark(condition, s.cfg.MinGCAge) || request.Limit < 1 || request.Limit > 1024 || request.Cursor != "" && chunk.ValidateHash(request.Cursor) != nil {
		return page, ErrInvalid
	}
	err := s.inventory.Update(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		marks := tx.Bucket(inventoryMarks)
		var mark gcMark
		if old := marks.Get([]byte("mark")); old != nil && json.Unmarshal(old, &mark) != nil {
			return ErrIntegrity
		}
		if mark.Epoch != request.Epoch {
			if request.Cursor != "" {
				return ErrProtected
			}
			mark = gcMark{condition, time.Now().UTC().Add(5 * time.Minute)}
			b, _ := json.Marshal(mark)
			if err := marks.Put([]byte("mark"), b); err != nil {
				return err
			}
		} else if !mark.Before.Equal(request.Before) || !time.Now().Before(mark.Expires) {
			return ErrProtected
		}
		cursor := tx.Bucket(inventoryObjects).Cursor()
		key, value := cursor.First()
		if request.Cursor != "" {
			key, value = cursor.Seek([]byte(request.Cursor))
			if string(key) == request.Cursor {
				key, value = cursor.Next()
			}
		}
		for ; key != nil; key, value = cursor.Next() {
			if len(page.Objects) == request.Limit {
				page.Next = page.Objects[len(page.Objects)-1].Descriptor.ObjectID
				break
			}
			var info ObjectInfo
			if len(value) > maxMetadataBytes || json.Unmarshal(value, &info) != nil || info.Descriptor.ObjectID != string(key) || info.Descriptor.Validate(s.cfg.MaxObjectBytes) != nil {
				return ErrIntegrity
			}
			page.Objects = append(page.Objects, info)
		}
		return nil
	})
	return page, err
}
func (s *Server) statObject(ctx context.Context, descriptor Descriptor) (ObjectInfo, error) {
	var result ObjectInfo
	err := s.inventory.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(inventoryObjects).Get([]byte(descriptor.ObjectID))
		if b == nil {
			return backend.ErrNotFound
		}
		if json.Unmarshal(b, &result) != nil || result.Descriptor != descriptor {
			return ErrConflict
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	d, err := s.loadDescriptor(ctx, descriptor.ObjectID)
	if err != nil || d != descriptor {
		return result, errors.Join(err, ErrConflict)
	}
	info, err := s.cfg.Backend.Stat(ctx, ObjectKey(descriptor))
	if err == nil && info.Size != descriptor.EncodedSize {
		err = ErrIntegrity
	}
	return result, err
}
func (s *Server) deleteObject(ctx context.Context, descriptor Descriptor, condition DeleteCondition, admit func() error) error {
	if !validMark(condition, s.cfg.MinGCAge) {
		return ErrProtected
	}
	// The transaction remains open across the two backend unlinks, preventing
	// another mark from replacing the authorized epoch mid-deletion. PUT holds
	// this object's lock, so a concurrent reupload renews protection first or
	// recreates a fresh protected object after this deletion has completed.
	return s.inventory.Update(func(tx *bolt.Tx) error {
		var info ObjectInfo
		if b := tx.Bucket(inventoryObjects).Get([]byte(descriptor.ObjectID)); b == nil {
			return backend.ErrNotFound
		} else if json.Unmarshal(b, &info) != nil || info.Descriptor != descriptor {
			return ErrConflict
		}
		if !info.DurableAt.Before(condition.Before) || time.Now().Before(info.ProtectedUntil) {
			return ErrProtected
		}
		var mark gcMark
		if json.Unmarshal(tx.Bucket(inventoryMarks).Get([]byte("mark")), &mark) != nil || mark.Epoch != condition.Epoch || !mark.Before.Equal(condition.Before) || !time.Now().Before(mark.Expires) {
			return ErrProtected
		}
		if err := admit(); err != nil {
			return err
		}
		if actual, err := s.loadDescriptor(ctx, descriptor.ObjectID); err != nil && !errors.Is(err, backend.ErrNotFound) {
			return err
		} else if err == nil && actual != descriptor {
			return ErrConflict
		}
		if err := s.cfg.Backend.Delete(ctx, ObjectKey(descriptor)); err != nil && !errors.Is(err, backend.ErrNotFound) {
			return err
		}
		if err := s.cfg.Backend.Delete(ctx, descriptorKey(descriptor.ObjectID)); err != nil && !errors.Is(err, backend.ErrNotFound) {
			return err
		}
		return tx.Bucket(inventoryObjects).Delete([]byte(descriptor.ObjectID))
	})
}

// Inventory requires the expected persistent disk incarnation, never merely
// a NodeID which could have been reassigned to an empty replacement disk.
func (c *Client) Inventory(ctx context.Context, node Node, incarnation string, request InventoryRequest) (InventoryPage, error) {
	return c.InventoryAt(ctx, node, incarnation, request)
}

// InventoryAt is the explicit-incarnation spelling of Inventory.
func (c *Client) InventoryAt(ctx context.Context, node Node, incarnation string, request InventoryRequest) (InventoryPage, error) {
	b, _ := json.Marshal(request)
	d, err := NewDescriptor(chunk.Hash(b), int64(len(b)), "raw", b)
	if err != nil {
		return InventoryPage{}, err
	}
	return c.inventoryFor(ctx, node, Transfer{Descriptor: d, NodeID: node.NodeID, StorageIncarnation: incarnation}, b)
}
func (c *Client) inventoryFor(ctx context.Context, node Node, tr Transfer, body []byte) (InventoryPage, error) {
	var page InventoryPage
	err := c.management(ctx, node, Inventory, tr, nil, body, &page)
	return page, err
}
func (c *Client) StatObject(ctx context.Context, node Node, tr Transfer) (ObjectInfo, error) {
	var info ObjectInfo
	err := c.management(ctx, node, Stat, tr, nil, nil, &info)
	if err == nil && info.Descriptor != tr.Descriptor {
		err = ErrIntegrity
	}
	return info, err
}
func (c *Client) DeleteObject(ctx context.Context, node Node, tr Transfer, condition DeleteCondition) error {
	tr.UploadID, tr.AttemptID = condition.Epoch, conditionHash(condition)
	var ack struct {
		Deleted bool `json:"deleted"`
	}
	if err := c.management(ctx, node, Delete, tr, &condition, nil, &ack); err != nil {
		return err
	}
	if !ack.Deleted {
		return ErrIntegrity
	}
	return nil
}
func (c *Client) management(ctx context.Context, node Node, op Operation, tr Transfer, condition *DeleteCondition, body []byte, result any) error {
	if validateNode(node, tr) != nil || tr.Descriptor.Validate(c.cfg.MaxObjectBytes) != nil || c.cfg.Authorize == nil || c.cfg.VerifyResponse == nil {
		return ErrInvalid
	}
	if err := c.acquire(ctx); err != nil {
		return err
	}
	defer func() { <-c.slots }()
	u, err := endpointURL(node.Endpoints[0], tr.Descriptor.ObjectID)
	if err != nil {
		return err
	}
	method := http.MethodDelete
	if op == Inventory {
		method, u = http.MethodPost, strings.TrimSuffix(u, tr.Descriptor.ObjectID)+"inventory"
	} else if op == Stat {
		method, u = http.MethodGet, u+"/stat"
	}
	r, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if err := SetTransfer(r, tr); err != nil {
		return err
	}
	if condition != nil {
		v, err := encodeHeader(condition)
		if err != nil {
			return err
		}
		r.Header.Set(DeleteConditionHeader, v)
	}
	if err := c.cfg.Authorize(r, op, tr); err != nil {
		return err
	}
	resp, err := c.http.Do(r)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusConflict {
			return ErrProtected
		}
		return fmt.Errorf("data maintenance HTTP %d", resp.StatusCode)
	}
	if resp.ContentLength < 0 || resp.ContentLength > maxInventoryBytes || resp.Header.Get(NodeHeader) != tr.NodeID || resp.Header.Get(StorageHeader) != tr.StorageIncarnation {
		return ErrIntegrity
	}
	if err := c.cfg.VerifyResponse(resp, op, tr); err != nil {
		return err
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxInventoryBytes+1))
	if err != nil || int64(len(b)) != resp.ContentLength || chunk.Hash(b) != resp.Header.Get(DescriptorHeader) {
		return errors.Join(err, ErrIntegrity)
	}
	if json.Unmarshal(b, result) != nil {
		return ErrIntegrity
	}
	return nil
}

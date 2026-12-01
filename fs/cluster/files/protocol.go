// Package files exposes authoritative namespace cores over WebSocket control
// RPC and bounded HTTP file transfers, with an injected metadata authority gate.
package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/core"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

const Version = 13
const NamespaceVersion = 14
const DefaultMaxIO = 4 << 20
const controlMessageBytes = 4 << 20

// MetadataState describes the metadata generation and committed position
// currently served by a namespace. The position must reflect the namespace's
// visible state, rather than a replica log which has not been published yet.
type MetadataState struct {
	Consistency option.ConsistencyMode
	HomeEpoch   string
	MinSeq      uint64
}

func normalizeMetadataState(state MetadataState) (MetadataState, error) {
	if state.Consistency == "" {
		state.Consistency = option.ConsistencyStrict
	}
	if state.Consistency != option.ConsistencyStrict && state.Consistency != option.ConsistencyEventual {
		return state, fmt.Errorf("unsupported remote consistency %q", state.Consistency)
	}
	normalized, err := (option.ConsistencyConfig{Mode: state.Consistency, HomeEpoch: state.HomeEpoch}).Normalize()
	if err != nil {
		return state, err
	}
	if normalized.HomeEpoch != state.HomeEpoch {
		return state, errors.New("remote home epoch is not canonical")
	}
	return state, nil
}

type VolumeInfo struct {
	NamespaceID   string `json:"namespace_id,omitempty"`
	Direct        bool   `json:"direct,omitempty"`
	PublishCommit bool   `json:"publish_commit,omitempty"`
	PublishBatch  bool   `json:"publish_batch,omitempty"`
	BeginPrepare  bool   `json:"begin_prepare,omitempty"`
	// CreatePrepare combines the optional create-with-lease mutation and the
	// first full-window begin/prepare in one authenticated control request. It
	// changes no Authority range, RF3 receipt, Lease/Fence/CAS or native Sync.
	CreatePrepare bool `json:"create_prepare,omitempty"`
	// CreateWithLease combines a new fixed/raw file and its first durable
	// writer-lease acquisition in one weighted Authority range. It is
	// advertised only when the server can also prepare the first upload.
	CreateWithLease bool `json:"create_with_lease,omitempty"`
	// WholeFileClose combines the final prepared-object publication with the
	// original server-side file Sync/Close lifecycle. It is only advertised for
	// the exact new-file first window returned by CreateWithLease.
	WholeFileClose     bool            `json:"whole_file_close,omitempty"`
	AtomicAppend       bool            `json:"atomic_append,omitempty"`
	WriterRenew        bool            `json:"writer_renew,omitempty"`
	WriterRenewObjects bool            `json:"writer_renew_objects,omitempty"`
	Encoder            string          `json:"encoder,omitempty"`
	Version            int             `json:"version"`
	VolumeID           string          `json:"volume_id"`
	Format             fsformat.Volume `json:"format"`
	DirectoryPageSize  int             `json:"directory_page_size"`
	HasWriteback       bool            `json:"has_writeback"`
	MaxIO              int             `json:"max_io"`
	NodeID             string          `json:"node_id"`
	MetadataChanges    bool            `json:"metadata_changes,omitempty"`
	// EntryVersioning advertises accepted-image compare-and-swap publication.
	// EntryPathVersioning additionally advertises atomic ancestry checks for
	// adapters that resolve textual paths before the final CAS.
	EntryVersioning     bool `json:"entry_versioning,omitempty"`
	EntryPathVersioning bool `json:"entry_path_versioning,omitempty"`
	// HomeEpoch and MinSeq fence clients to an authority generation and the
	// minimum committed sequence observed by this service.
	HomeEpoch string `json:"home_epoch,omitempty"`
	MinSeq    uint64 `json:"min_seq,omitempty"`
	// Consistency is the server's admission policy. Strict clients reject an
	// eventual server; an omitted value preserves the legacy strict policy.
	Consistency option.ConsistencyMode `json:"consistency,omitempty"`
}

type request struct {
	Publications   []directPublication     `json:"publications,omitempty"`
	Contents       []contentProbe          `json:"contents,omitempty"`
	ChangesAfter   meta.ChangeCursor       `json:"changes_after,omitzero"`
	XattrName      []byte                  `json:"xattr_name,omitempty"`
	XattrValue     []byte                  `json:"xattr_value,omitempty"`
	XattrFlags     uint32                  `json:"xattr_flags,omitempty"`
	Rdev           uint32                  `json:"rdev,omitempty"`
	GrantFormat    int                     `json:"grant_format,omitempty"`
	Lease          string                  `json:"lease,omitempty"`
	LeaseEpoch     uint64                  `json:"lease_epoch,omitempty"`
	LeaseFence     uint64                  `json:"lease_fence,omitempty"`
	ObjectID       string                  `json:"object_id,omitempty"`
	Descriptor     *clusterdata.Descriptor `json:"descriptor,omitempty"`
	Reference      wireRef                 `json:"reference,omitempty"`
	References     []wireRef               `json:"references,omitempty"`
	Receipts       []clusterdata.Receipt   `json:"receipts,omitempty"`
	Session        string                  `json:"session"`
	Handle         string                  `json:"handle,omitempty"`
	Inode          uint64                  `json:"inode,omitempty"`
	Parent         uint64                  `json:"parent,omitempty"`
	Name           string                  `json:"name,omitempty"`
	NewParent      uint64                  `json:"new_parent,omitempty"`
	NewName        string                  `json:"new_name,omitempty"`
	RenameFlags    meta.RenameFlags        `json:"rename_flags,omitempty"`
	UnlinkKind     meta.UnlinkKind         `json:"unlink_kind,omitempty"`
	Target         []byte                  `json:"target,omitempty"`
	Kind           meta.Kind               `json:"kind,omitempty"`
	Mode           uint32                  `json:"mode,omitempty"`
	UID            uint32                  `json:"uid,omitempty"`
	GID            uint32                  `json:"gid,omitempty"`
	Cursor         string                  `json:"cursor,omitempty"`
	Limit          int                     `json:"limit,omitempty"`
	Attr           core.AttrUpdate         `json:"attr,omitempty"`
	Offset         int64                   `json:"offset,omitempty"`
	Size           int64                   `json:"size,omitempty"`
	Hash           string                  `json:"hash,omitempty"`
	Backend        bool                    `json:"backend,omitempty"`
	ReadOnly       bool                    `json:"read_only,omitempty"`
	Expected       *meta.EntryVersion      `json:"expected,omitempty"`
	SourceExpected *meta.EntryVersion      `json:"source_expected,omitempty"`
	PathGuarded    bool                    `json:"path_guarded,omitempty"`
	Ancestry       []meta.DentryVersion    `json:"ancestry,omitempty"`
}

type plan struct {
	ID          string              `json:"id"`
	Object      cluster.ObjectScope `json:"object"`
	Credentials cluster.Credentials `json:"credentials"`
	Operation   string              `json:"operation"`
	NodeID      string              `json:"node_id"`
	Expires     time.Time           `json:"expires"`
}

type reply struct {
	// Only fallback/busy prove that begin_prepare never invoked Acquire.
	BeginPrepareStatus string               `json:"begin_prepare_status,omitempty"`
	CreateLeaseStatus  string               `json:"create_lease_status,omitempty"`
	Objects            []directObject       `json:"objects,omitempty"`
	Changes            *metadataChangeReply `json:"changes,omitempty"`
	XattrValue         []byte               `json:"xattr_value,omitempty"`
	Direct             *directPlan          `json:"direct,omitempty"`
	// CreateDirect is the original create-with-lease plan returned beside a
	// prepared first-window Direct by the fused create/prepare method. Its
	// absence never authorizes a caller to infer that no create happened.
	CreateDirect    *directPlan        `json:"create_direct,omitempty"`
	Object          *directObject      `json:"object,omitempty"`
	Errno           uint32             `json:"errno,omitempty"`
	Message         string             `json:"message,omitempty"`
	Volume          *VolumeInfo        `json:"volume,omitempty"`
	Entry           meta.Entry         `json:"entry,omitempty"`
	Entries         []meta.Entry       `json:"entries,omitempty"`
	Handle          string             `json:"handle,omitempty"`
	Plan            *plan              `json:"plan,omitempty"`
	N               int                `json:"n,omitempty"`
	Target          []byte             `json:"target,omitempty"`
	Version         *meta.EntryVersion `json:"version,omitempty"`
	Conflict        bool               `json:"conflict,omitempty"`
	WholeFileStatus string             `json:"whole_file_status,omitempty"`
}

func failure(err error) reply {
	if err == nil {
		return reply{}
	}
	return reply{Errno: uint32(core.Errno(err)), Message: err.Error(), Conflict: errors.Is(err, meta.ErrVersionConflict)}
}

func (r reply) err() error {
	if r.Errno == 0 {
		return nil
	}
	status := syscall.Errno(r.Errno)
	var storage error
	switch status {
	case syscall.ENOENT:
		storage = meta.ErrNotFound
	case syscall.EEXIST:
		storage = meta.ErrExists
	case syscall.ENOTDIR:
		storage = meta.ErrNotDirectory
	case syscall.EISDIR:
		storage = meta.ErrIsDirectory
	case syscall.ENOTEMPTY:
		storage = meta.ErrNotEmpty
	}
	if r.Conflict {
		storage = errors.Join(storage, meta.ErrVersionConflict)
	}
	return fmt.Errorf("%s: %w", r.Message, errors.Join(status, storage))
}

func stripEntry(e meta.Entry) meta.Entry { e.Chunks = nil; return e }

func decodeRequest(raw json.RawMessage) (request, error) {
	var q request
	if err := json.Unmarshal(raw, &q); err != nil {
		return q, err
	}
	if q.Session == "" || len(q.Session) > 128 {
		return q, errors.New("session required")
	}
	return q, nil
}

func call(ctx context.Context, rpc *cluster.RPCClient, method string, q request) (reply, error) {
	var r reply
	if err := rpc.Call(ctx, method, q, &r); err != nil {
		var rpcErr *cluster.RPCError
		if errors.As(err, &rpcErr) {
			switch rpcErr.Code {
			case cluster.CodePermissionDenied, cluster.CodeUnauthenticated:
				err = errors.Join(err, syscall.EACCES)
			case cluster.CodeResourceExhausted:
				err = errors.Join(err, syscall.EAGAIN)
			case cluster.CodeCanceled:
				err = errors.Join(err, context.Canceled)
			case cluster.CodeDeadlineExceeded:
				err = errors.Join(err, context.DeadlineExceeded)
			}
		}
		return r, fmt.Errorf("%s: %w", method, err)
	}
	return r, r.err()
}

// Package files exposes authoritative namespace cores over WebSocket control
// RPC and bounded HTTP file transfers, with an injected metadata authority gate.
package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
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

// CreateBatchItem identifies one fixed/raw file in an optional
// create-with-lease batch. Every item shares the request parent and receives
// its own handle, namespace entry and first-window direct plan.
type CreateBatchItem struct {
	Parent uint64 `json:"parent,omitempty"`
	Name   string `json:"name"`
	Size   int64  `json:"size"`
}

const maxCreateBatchItems = meta.MaxPreparedCreateBatch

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
	NamespaceID string `json:"namespace_id,omitempty"`
	Direct      bool   `json:"direct,omitempty"`
	// FastLocalWrite advertises the one-round-trip static-identity write lane
	// used only by a local-export service. It does not replace the distributed
	// direct protocol or alter the core durability boundary.
	FastLocalWrite bool `json:"fast_local_write,omitempty"`
	// DirectReadBatch advertises bounded multi-window direct read plans. It is
	// additive; clients keep the one-window direct.read path for old peers.
	DirectReadBatch bool `json:"direct_read_batch,omitempty"`
	PublishCommit   bool `json:"publish_commit,omitempty"`
	// RawFirst advertises that new direct objects are acknowledged as raw
	// representations and compacted by an independently owned worker after the
	// namespace mapping is durable. It is optional for old peers.
	RawFirst     bool `json:"raw_first,omitempty"`
	PublishBatch bool `json:"publish_batch,omitempty"`
	BeginPrepare bool `json:"begin_prepare,omitempty"`
	// BeginPrepareFullWindow extends BeginPrepare to complete chunk-aligned
	// windows after the first one. Old peers may advertise BeginPrepare while
	// omitting this field, so clients must retain the scalar begin+prepare path
	// for non-zero windows unless this capability is explicit.
	BeginPrepareFullWindow bool `json:"begin_prepare_full_window,omitempty"`
	// BeginPrepareBatch advertises the optional bounded K-file first-window
	// control request. It is immutable for the session and only applies to the
	// fixed/raw whole-file batch path; each item retains its own lease, object,
	// RF3 and final publication boundaries.
	BeginPrepareBatch bool `json:"begin_prepare_batch,omitempty"`
	// CreatePrepare combines the optional create-with-lease mutation and the
	// first full-window begin/prepare in one authenticated control request. It
	// changes no Authority range, RF3 receipt, Lease/Fence/CAS or native Sync.
	CreatePrepare bool `json:"create_prepare,omitempty"`
	// CreateWithLease combines a new fixed/raw file and its first durable
	// writer-lease acquisition in one weighted Authority range. It is
	// advertised only when the server can also prepare the first upload.
	CreateWithLease bool `json:"create_with_lease,omitempty"`
	// CreateWithLeaseBatch commits one bounded same-parent namespace create
	// batch followed by one durable writerlease command per member. It is only
	// advertised when the server can also use the existing first-window paths.
	CreateWithLeaseBatch bool `json:"create_with_lease_batch,omitempty"`
	// CreateWithLeaseMultiParentBatch advertises the same one-command batch
	// with an explicit parent on every item. It requires CreateWithLeaseBatch.
	CreateWithLeaseMultiParentBatch bool `json:"create_with_lease_multi_parent_batch,omitempty"`
	// WholeFileClose combines the final prepared-object publication with the
	// original server-side file Sync/Close lifecycle. It is only advertised for
	// the exact new-file first window returned by CreateWithLease.
	WholeFileClose bool `json:"whole_file_close,omitempty"`
	// WholeFileCloseBatch publishes K prepared new objects and their K
	// namespace mappings in one ordered placement+namespace range, then closes
	// the K exact handles. It requires the create batch and whole-file close
	// prerequisites and changes no RF3, Lease/Fence/CAS or Sync boundary.
	WholeFileCloseBatch bool            `json:"whole_file_close_batch,omitempty"`
	AtomicAppend        bool            `json:"atomic_append,omitempty"`
	WriterRenew         bool            `json:"writer_renew,omitempty"`
	WriterRenewObjects  bool            `json:"writer_renew_objects,omitempty"`
	Encoder             string          `json:"encoder,omitempty"`
	Version             int             `json:"version"`
	VolumeID            string          `json:"volume_id"`
	Format              fsformat.Volume `json:"format"`
	DirectoryPageSize   int             `json:"directory_page_size"`
	HasWriteback        bool            `json:"has_writeback"`
	MaxIO               int             `json:"max_io"`
	NodeID              string          `json:"node_id"`
	MetadataChanges     bool            `json:"metadata_changes,omitempty"`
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
	// StatFS is a point-in-time capacity sample from the authoritative core.
	// It is optional so old servers and object backends without a capacity
	// provider remain distinguishable from a real zero-sized filesystem.
	StatFS *core.FSStats `json:"statfs,omitempty"`
}

type request struct {
	Items        []CreateBatchItem       `json:"items,omitempty"`
	Publications []directPublication     `json:"publications,omitempty"`
	Contents     []contentProbe          `json:"contents,omitempty"`
	ChangesAfter meta.ChangeCursor       `json:"changes_after,omitzero"`
	XattrName    []byte                  `json:"xattr_name,omitempty"`
	XattrValue   []byte                  `json:"xattr_value,omitempty"`
	XattrFlags   uint32                  `json:"xattr_flags,omitempty"`
	Rdev         uint32                  `json:"rdev,omitempty"`
	GrantFormat  int                     `json:"grant_format,omitempty"`
	Lease        string                  `json:"lease,omitempty"`
	LeaseEpoch   uint64                  `json:"lease_epoch,omitempty"`
	LeaseFence   uint64                  `json:"lease_fence,omitempty"`
	ObjectID     string                  `json:"object_id,omitempty"`
	Descriptor   *clusterdata.Descriptor `json:"descriptor,omitempty"`
	Reference    wireRef                 `json:"reference,omitzero"`
	References   []wireRef               `json:"references,omitempty"`
	Receipts     []clusterdata.Receipt   `json:"receipts,omitempty"`
	// BatchClose is populated only by the strict method-specific decoder for
	// direct.publish_commit_close_batch; the generic dispatcher never accepts
	// these ownership fields under any other method.
	BatchClose []publishCloseBatchItemRequest `json:"-"`
	// BatchBeginPrepare is populated only by the strict method-specific decoder
	// for direct.begin_prepare_batch.
	BatchBeginPrepare []directBeginPrepareBatchItem `json:"-"`
	// batchReservedSlots is the plan budget this request already reserved from
	// the caller-owned batch admission. The per-item capacity check subtracts
	// exactly this count so a batch that is itself filling the budget cannot
	// block its own later items. Never decoded from the wire.
	batchReservedSlots int `json:"-"`
	// batchDeferredGrants is set only by the server-side prepare-batch loop. It
	// collects unsigned replica grants so the whole batch shares one fresh
	// generation-bound Authority view instead of taking one view per file.
	batchDeferredGrants *directDeferredGrants `json:"-"`
	Session             string                `json:"session"`
	Handle              string                `json:"handle,omitempty"`
	Inode               uint64                `json:"inode,omitempty"`
	Parent              uint64                `json:"parent,omitempty"`
	Name                string                `json:"name,omitempty"`
	NewParent           uint64                `json:"new_parent,omitempty"`
	NewName             string                `json:"new_name,omitempty"`
	RenameFlags         meta.RenameFlags      `json:"rename_flags,omitempty"`
	UnlinkKind          meta.UnlinkKind       `json:"unlink_kind,omitempty"`
	Target              []byte                `json:"target,omitempty"`
	Kind                meta.Kind             `json:"kind,omitempty"`
	Mode                uint32                `json:"mode,omitempty"`
	UID                 uint32                `json:"uid,omitempty"`
	GID                 uint32                `json:"gid,omitempty"`
	Cursor              string                `json:"cursor,omitempty"`
	Limit               int                   `json:"limit,omitempty"`
	Attr                core.AttrUpdate       `json:"attr,omitzero"`
	Offset              int64                 `json:"offset,omitempty"`
	Size                int64                 `json:"size,omitempty"`
	Hash                string                `json:"hash,omitempty"`
	Backend             bool                  `json:"backend,omitempty"`
	ReadOnly            bool                  `json:"read_only,omitempty"`
	Expected            *meta.EntryVersion    `json:"expected,omitempty"`
	SourceExpected      *meta.EntryVersion    `json:"source_expected,omitempty"`
	PathGuarded         bool                  `json:"path_guarded,omitempty"`
	Ancestry            []meta.DentryVersion  `json:"ancestry,omitempty"`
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
	BeginPrepareStatus  string                 `json:"begin_prepare_status,omitempty"`
	CreateLeaseStatus   string                 `json:"create_lease_status,omitempty"`
	CreateBatchStatus   string                 `json:"create_batch_status,omitempty"`
	CreateBatchSequence uint64                 `json:"create_batch_sequence,omitempty"`
	CreateBatch         []createBatchItemReply `json:"create_batch,omitempty"`
	Objects             []directObject         `json:"objects,omitempty"`
	Changes             *metadataChangeReply   `json:"changes,omitempty"`
	XattrValue          []byte                 `json:"xattr_value,omitempty"`
	Direct              *directPlan            `json:"direct,omitempty"`
	DirectPlans         []directPlan           `json:"direct_plans,omitempty"`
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

type createBatchItemReply struct {
	Handle   string     `json:"handle"`
	Entry    meta.Entry `json:"entry"`
	Direct   directPlan `json:"direct"`
	Sequence uint64     `json:"sequence"`
}

// createWithLeaseBatchRequest is the complete wire surface of the optional
// batch method. In particular, it cannot accidentally accept ownership,
// transfer, or descriptor fields that belong to a different files RPC.
type createWithLeaseBatchRequest struct {
	Session     string            `json:"session"`
	Parent      uint64            `json:"parent,omitempty"`
	Items       []CreateBatchItem `json:"items"`
	GrantFormat int               `json:"grant_format,omitempty"`
}

// directBeginPrepareBatchItem is one exact first-window request. The item
// carries all content identity explicitly so the server never infers a hash,
// size or handle from another item in the batch.
type directBeginPrepareBatchItem struct {
	Handle      string                  `json:"handle"`
	Size        int64                   `json:"size"`
	GrantFormat int                     `json:"grant_format,omitempty"`
	Descriptor  *clusterdata.Descriptor `json:"descriptor"`
	Reference   wireRef                 `json:"reference"`
}

type directBeginPrepareBatchRequest struct {
	Session string                        `json:"session"`
	Items   []directBeginPrepareBatchItem `json:"items"`
}

type directBeginPrepareBatchItemReply struct {
	Status  string        `json:"status,omitempty"`
	Direct  *directPlan   `json:"direct,omitempty"`
	Object  *directObject `json:"object,omitempty"`
	Errno   uint32        `json:"errno,omitempty"`
	Message string        `json:"message,omitempty"`
}

type directBeginPrepareBatchReply struct {
	Items []directBeginPrepareBatchItemReply `json:"items"`
}

func decodeDirectBeginPrepareBatchRequest(raw json.RawMessage) (request, error) {
	var wire directBeginPrepareBatchRequest
	if err := decodeStrictJSON(raw, &wire); err != nil {
		return request{}, err
	}
	if wire.Session == "" || len(wire.Session) > 128 {
		return request{}, errors.New("session required")
	}
	return request{Session: wire.Session, BatchBeginPrepare: wire.Items}, nil
}

func decodeDirectBeginPrepareBatchReply(raw json.RawMessage) (directBeginPrepareBatchReply, error) {
	var wire directBeginPrepareBatchReply
	if err := decodeStrictJSON(raw, &wire); err != nil {
		return directBeginPrepareBatchReply{}, err
	}
	return wire, nil
}

// createWithLeaseBatchDirectReply deliberately mirrors an empty first-window
// direct plan instead of reusing directPlan's permissive custom decoder.
// Leaves and credentials are decoded only so the batch client can reject any
// grant-bearing response as contradictory ownership.
type createWithLeaseBatchDirectReply struct {
	GrantFormat int                        `json:"grant_format,omitempty"`
	ID          string                     `json:"id,omitempty"`
	LeaseEpoch  uint64                     `json:"lease_epoch,omitempty"`
	LeaseFence  uint64                     `json:"lease_fence,omitempty"`
	Version     string                     `json:"version"`
	Size        int64                      `json:"size"`
	Index       int                        `json:"index"`
	Ref         wireRef                    `json:"ref"`
	Leaves      map[string]json.RawMessage `json:"leaves,omitempty"`
	Credentials []json.RawMessage          `json:"credentials,omitempty"`
	Expires     time.Time                  `json:"expires"`
	RenewAfter  time.Time                  `json:"renew_after,omitempty"`
}

func (r createWithLeaseBatchDirectReply) plan() (directPlan, error) {
	if len(r.Leaves) != 0 || len(r.Credentials) != 0 {
		return directPlan{}, errors.New("create-with-lease batch plan retained content grants")
	}
	return directPlan{
		GrantFormat: r.GrantFormat,
		ID:          r.ID,
		LeaseEpoch:  r.LeaseEpoch,
		LeaseFence:  r.LeaseFence,
		Version:     r.Version,
		Size:        r.Size,
		Index:       r.Index,
		Ref:         r.Ref,
		Expires:     r.Expires,
		RenewAfter:  r.RenewAfter,
	}, nil
}

type createWithLeaseBatchItemReply struct {
	Handle   string                          `json:"handle"`
	Entry    meta.Entry                      `json:"entry"`
	Direct   createWithLeaseBatchDirectReply `json:"direct"`
	Sequence uint64                          `json:"sequence"`
}

// createWithLeaseBatchReply is method-specific so the strict decoder rejects
// fields that are merely recognized by the shared files reply. The ownership
// fields below remain typed to detect contradictory success/fallback states.
type createWithLeaseBatchReply struct {
	CreateLeaseStatus   string                           `json:"create_lease_status,omitempty"`
	CreateBatchStatus   string                           `json:"create_batch_status,omitempty"`
	CreateBatchSequence uint64                           `json:"create_batch_sequence,omitempty"`
	CreateBatch         []createWithLeaseBatchItemReply  `json:"create_batch,omitempty"`
	Errno               uint32                           `json:"errno,omitempty"`
	Message             string                           `json:"message,omitempty"`
	Conflict            bool                             `json:"conflict,omitempty"`
	Handle              string                           `json:"handle,omitempty"`
	Entry               meta.Entry                       `json:"entry,omitempty"`
	Direct              *createWithLeaseBatchDirectReply `json:"direct,omitempty"`
}

func (r createWithLeaseBatchReply) internalReply() (reply, error) {
	out := reply{
		CreateLeaseStatus:   r.CreateLeaseStatus,
		CreateBatchStatus:   r.CreateBatchStatus,
		CreateBatchSequence: r.CreateBatchSequence,
		Errno:               r.Errno,
		Message:             r.Message,
		Conflict:            r.Conflict,
		Handle:              r.Handle,
		Entry:               r.Entry,
		CreateBatch:         make([]createBatchItemReply, len(r.CreateBatch)),
	}
	if r.Direct != nil {
		plan, err := r.Direct.plan()
		if err != nil {
			return reply{}, err
		}
		out.Direct = &plan
	}
	for index, item := range r.CreateBatch {
		plan, err := item.Direct.plan()
		if err != nil {
			return reply{}, err
		}
		out.CreateBatch[index] = createBatchItemReply{
			Handle:   item.Handle,
			Entry:    item.Entry,
			Direct:   plan,
			Sequence: item.Sequence,
		}
	}
	return out, nil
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

// decodeStrictJSON accepts exactly one JSON value and rejects duplicate object
// keys at every depth. encoding/json otherwise silently keeps the last
// duplicate. It also verifies that every object key exactly matches the schema
// reflected by out: Go's field matching accepts case variants, so a strict wire
// must reject aliases such as "Session" or "\u0053ession". The canonical
// comparison tolerates insignificant whitespace and key order only.
func decodeStrictJSON(raw []byte, out any) error {
	if err := inspectJSONValueStrict(raw); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("multiple JSON values")
	}
	return validateJSONSchemaKeys(raw, reflect.TypeOf(out))
}

var (
	jsonRawMessageType  = reflect.TypeOf(json.RawMessage{})
	jsonUnmarshalerType = reflect.TypeOf((*json.Unmarshaler)(nil)).Elem()
	jsonTimeType        = reflect.TypeOf(time.Time{})
)

// validateJSONSchemaKeys walks the raw value alongside the reflected Go type and
// requires every object key to match an exact JSON tag or field name. Go's
// decoder selects fields case-insensitively, so "Session" would otherwise
// address "session". Map keys and opaque RawMessage/Unmarshaler values remain
// caller-defined; duplicate keys are rejected separately at every depth.
func validateJSONSchemaKeys(data []byte, target reflect.Type) error {
	if target == nil {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	return validateJSONShape(decoder, target)
}

func jsonFieldTypes(t reflect.Type) map[string]reflect.Type {
	fields := make(map[string]reflect.Type)
	for index := 0; index < t.NumField(); index++ {
		field := t.Field(index)
		if field.PkgPath != "" {
			continue
		}
		tag := field.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name := tag
		if comma := strings.IndexByte(tag, ','); comma >= 0 {
			name = tag[:comma]
		}
		if name == "" {
			if field.Anonymous {
				embedded := field.Type
				for embedded.Kind() == reflect.Pointer {
					embedded = embedded.Elem()
				}
				if embedded.Kind() == reflect.Struct {
					for key, value := range jsonFieldTypes(embedded) {
						fields[key] = value
					}
					continue
				}
			}
			name = field.Name
		}
		fields[name] = field.Type
	}
	return fields
}

func validateJSONShape(decoder *json.Decoder, t reflect.Type) error {
	if t.Kind() == reflect.Pointer {
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return err
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return nil
		}
		nested := json.NewDecoder(bytes.NewReader(raw))
		nested.UseNumber()
		return validateJSONShape(nested, t.Elem())
	}
	if t == jsonRawMessageType || t == jsonTimeType || t.Kind() == reflect.Interface ||
		reflect.PointerTo(t).Implements(jsonUnmarshalerType) || t.Implements(jsonUnmarshalerType) {
		var raw json.RawMessage
		return decoder.Decode(&raw)
	}
	switch t.Kind() {
	case reflect.Struct:
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if token == nil {
			return nil
		}
		if delim, ok := token.(json.Delim); !ok || delim != '{' {
			return fmt.Errorf("field %v requires a JSON object", t)
		}
		fields := jsonFieldTypes(t)
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("JSON object key is not a string")
			}
			fieldType, known := fields[key]
			if !known {
				return fmt.Errorf("unknown JSON field %q: keys must exactly match the schema", key)
			}
			if err := validateJSONShape(decoder, fieldType); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil {
			return err
		}
		if closing != json.Delim('}') {
			return errors.New("unterminated JSON object")
		}
		return nil
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return decoder.Decode(new(json.RawMessage))
		}
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if token == nil {
			return nil
		}
		if delim, ok := token.(json.Delim); !ok || delim != '[' {
			return fmt.Errorf("field %v requires a JSON array", t)
		}
		for decoder.More() {
			if err := validateJSONShape(decoder, t.Elem()); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil {
			return err
		}
		if closing != json.Delim(']') {
			return errors.New("unterminated JSON array")
		}
		return nil
	case reflect.Map:
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if token == nil {
			return nil
		}
		if delim, ok := token.(json.Delim); !ok || delim != '{' {
			return fmt.Errorf("field %v requires a JSON object", t)
		}
		for decoder.More() {
			if _, err := decoder.Token(); err != nil {
				return err
			}
			if err := validateJSONShape(decoder, t.Elem()); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil {
			return err
		}
		if closing != json.Delim('}') {
			return errors.New("unterminated JSON object")
		}
		return nil
	default:
		var raw json.RawMessage
		return decoder.Decode(&raw)
	}
}

func inspectJSONValueStrict(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := inspectJSONStrictValue(decoder); err != nil {
		return err
	}
	if token, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err != nil {
			return fmt.Errorf("trailing data: %w", err)
		}
		return fmt.Errorf("trailing JSON value %v", token)
	}
	return nil
}

func inspectJSONStrictValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("JSON object key is not a string")
			}
			if _, duplicate := seen[key]; duplicate {
				return fmt.Errorf("duplicate JSON field %q", key)
			}
			seen[key] = struct{}{}
			if err := inspectJSONStrictValue(decoder); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil {
			return err
		}
		if closing != json.Delim('}') {
			return errors.New("unterminated JSON object")
		}
		return nil
	case '[':
		for decoder.More() {
			if err := inspectJSONStrictValue(decoder); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil {
			return err
		}
		if closing != json.Delim(']') {
			return errors.New("unterminated JSON array")
		}
		return nil
	default:
		return fmt.Errorf("unexpected JSON delimiter %q", delim)
	}
}

func decodeBatchRequest(raw json.RawMessage) (request, error) {
	var wire createWithLeaseBatchRequest
	if err := decodeStrictJSON(raw, &wire); err != nil {
		return request{}, err
	}
	if wire.Session == "" || len(wire.Session) > 128 {
		return request{}, errors.New("session required")
	}
	return request{
		Session:     wire.Session,
		Parent:      wire.Parent,
		Items:       wire.Items,
		GrantFormat: wire.GrantFormat,
	}, nil
}

func decodeCreateWithLeaseBatchReply(raw json.RawMessage) (reply, error) {
	var wire createWithLeaseBatchReply
	if err := decodeStrictJSON(raw, &wire); err != nil {
		return reply{}, err
	}
	return wire.internalReply()
}

// publishCloseBatchItemRequest is one exact published object/handle pair in the
// optional multi-file final request. The server never infers an ownership field
// from a different item or from the session-level request.
type publishCloseBatchItemRequest struct {
	Handle   string                `json:"handle"`
	Lease    string                `json:"lease"`
	ObjectID string                `json:"object_id"`
	Receipts []clusterdata.Receipt `json:"receipts,omitempty"`
}

type publishCloseBatchRequest struct {
	Session string                         `json:"session"`
	Items   []publishCloseBatchItemRequest `json:"items"`
}

type publishCloseBatchItemResult struct {
	Status  string        `json:"status,omitempty"`
	Errno   uint32        `json:"errno,omitempty"`
	Message string        `json:"message,omitempty"`
	Object  *directObject `json:"object,omitempty"`
}

type publishCloseBatchReply struct {
	Items []publishCloseBatchItemResult `json:"items"`
}

func decodePublishCloseBatchRequest(raw json.RawMessage) (request, error) {
	var wire publishCloseBatchRequest
	if err := decodeStrictJSON(raw, &wire); err != nil {
		return request{}, err
	}
	if wire.Session == "" || len(wire.Session) > 128 {
		return request{}, errors.New("session required")
	}
	return request{Session: wire.Session, BatchClose: wire.Items}, nil
}

func decodePublishCloseBatchReply(raw json.RawMessage) (publishCloseBatchReply, error) {
	var wire publishCloseBatchReply
	if err := decodeStrictJSON(raw, &wire); err != nil {
		return publishCloseBatchReply{}, err
	}
	return wire, nil
}

func callResult(ctx context.Context, rpc *cluster.RPCClient, method string, args, result any) error {
	if err := rpc.Call(ctx, method, args, result); err != nil {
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
		return fmt.Errorf("%s: %w", method, err)
	}
	return nil
}

func call(ctx context.Context, rpc *cluster.RPCClient, method string, q request) (reply, error) {
	var r reply
	if err := callResult(ctx, rpc, method, q, &r); err != nil {
		return r, err
	}
	return r, r.err()
}

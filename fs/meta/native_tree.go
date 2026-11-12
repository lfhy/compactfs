package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"sync/atomic"
)

// A published AVL node belongs to every View which has captured its root.
// A prepare attempt may mutate only nodes bearing its private generation.
// No reader holds a lock during I/O.
type nativeNode struct {
	key         string
	value       []byte
	left, right *nativeNode
	height      uint64 // low 8 bits: AVL height; high 56: private owner generation
}

const nativeHeightBits = 8
const nativeHeightMask = uint64(1<<nativeHeightBits - 1)
const nativeOwnerLimit = ^uint64(0) >> nativeHeightBits
const nativeOwnerFunctionalPrefix = 4
const nativeOwnerPrefixStart = nativeOwnerLimit + 1
const nativeOwnerPrefixEnd = nativeOwnerLimit + nativeOwnerFunctionalPrefix
const nativeOwnerExhausted = nativeOwnerPrefixEnd + 1

func nativeHeight(n *nativeNode) int {
	if n == nil {
		return 0
	}
	return int(n.height & nativeHeightMask)
}
func nativeMake(key string, value []byte, left, right *nativeNode) *nativeNode {
	h := nativeHeight(left)
	if r := nativeHeight(right); r > h {
		h = r
	}
	return &nativeNode{key: key, value: value, left: left, right: right, height: uint64(h + 1)}
}
func nativeBalance(key string, value []byte, left, right *nativeNode) *nativeNode {
	if nativeHeight(left)-nativeHeight(right) > 1 {
		if nativeHeight(left.left) < nativeHeight(left.right) {
			pivot := left.right
			left = nativeMake(pivot.key, pivot.value, nativeMake(left.key, left.value, left.left, pivot.left), pivot.right)
		}
		return nativeMake(left.key, left.value, left.left, nativeMake(key, value, left.right, right))
	}
	if nativeHeight(right)-nativeHeight(left) > 1 {
		if nativeHeight(right.right) < nativeHeight(right.left) {
			pivot := right.left
			right = nativeMake(pivot.key, pivot.value, pivot.left, nativeMake(right.key, right.value, pivot.right, right.right))
		}
		return nativeMake(right.key, right.value, nativeMake(key, value, left, right.left), right.right)
	}
	return nativeMake(key, value, left, right)
}
func nativePut(n *nativeNode, key string, value []byte) *nativeNode {
	if n == nil {
		return nativeMake(key, value, nil, nil)
	}
	if key < n.key {
		return nativeBalance(n.key, n.value, nativePut(n.left, key, value), n.right)
	}
	if key > n.key {
		return nativeBalance(n.key, n.value, n.left, nativePut(n.right, key, value))
	}
	return nativeMake(key, value, n.left, n.right)
}
func nativeDelete(n *nativeNode, key string) *nativeNode {
	if n == nil {
		return nil
	}
	if key < n.key {
		return nativeBalance(n.key, n.value, nativeDelete(n.left, key), n.right)
	}
	if key > n.key {
		return nativeBalance(n.key, n.value, n.left, nativeDelete(n.right, key))
	}
	if n.left == nil {
		return n.right
	}
	if n.right == nil {
		return n.left
	}
	v := n.right
	for v.left != nil {
		v = v.left
	}
	return nativeBalance(v.key, v.value, n.left, nativeDelete(n.right, v.key))
}

// Generation IDs are process-wide, including different engines and standalone
// write transactions. They never wrap or get reused: exhaustion permanently
// selects functional COW instead of allowing edits to an old published root.
type nativeOwnerSequence struct{ value atomic.Uint64 }

func (s *nativeOwnerSequence) next() uint64 {
	for current := s.value.Load(); current < nativeOwnerLimit; current = s.value.Load() {
		if s.value.CompareAndSwap(current, current+1) {
			return current + 1
		}
	}
	return 0
}

var nativeOwnerIDs nativeOwnerSequence

// nativeTreeOwner lasts for one unpublished prepare attempt, including all its
// callbacks. Generation tags share the height word (64-byte nodes on amd64).
// Freezing discards the current ID; the next activation obtains a fresh one,
// so later edits copy paths captured by an iterator.
// Values remain immutable even when their private node is reused.
type nativeTreeOwner struct {
	// Zero has no edits, PrefixStart..PrefixEnd count functional edits, and
	// Exhausted permanently uses functional COW. Only 1..OwnerLimit may stamp.
	generation uint64
}

// Small transactions retain the original functional path. The fifth edit in
// an attempt enables reuse across its remaining callbacks, without an owner
// allocation or global atomic operation on the first four edits.
func (o *nativeTreeOwner) prepareMutation() bool {
	if o.generation == 0 {
		o.generation = nativeOwnerPrefixStart
		return false
	}
	if o.generation <= nativeOwnerLimit {
		return true
	}
	if o.generation < nativeOwnerPrefixEnd {
		o.generation++
		return false
	}
	if o.generation == nativeOwnerExhausted {
		return false
	}
	o.generation = nativeOwnerIDs.next()
	if o.generation == 0 {
		o.generation = nativeOwnerExhausted
		return false
	}
	return true
}
func (o *nativeTreeOwner) freeze() {
	if o.generation != nativeOwnerExhausted {
		o.generation = 0
	}
}
func (o *nativeTreeOwner) stamp(n *nativeNode) *nativeNode {
	n.height = o.generation<<nativeHeightBits | n.height&nativeHeightMask
	return n
}
func (o *nativeTreeOwner) own(n *nativeNode) *nativeNode {
	if o.generation != 0 && n.height>>nativeHeightBits == o.generation {
		return n
	}
	copy := *n
	return o.stamp(&copy)
}
func nativeFixHeight(n *nativeNode) {
	height := nativeHeight(n.left)
	if right := nativeHeight(n.right); right > height {
		height = right
	}
	n.height = n.height&^nativeHeightMask | uint64(height+1)
}
func (o *nativeTreeOwner) rotateLeft(n *nativeNode) *nativeNode {
	pivot := o.own(n.right)
	n.right, pivot.left = pivot.left, n
	nativeFixHeight(n)
	nativeFixHeight(pivot)
	return pivot
}
func (o *nativeTreeOwner) rotateRight(n *nativeNode) *nativeNode {
	pivot := o.own(n.left)
	n.left, pivot.right = pivot.right, n
	nativeFixHeight(n)
	nativeFixHeight(pivot)
	return pivot
}
func (o *nativeTreeOwner) balance(n *nativeNode) *nativeNode {
	if nativeHeight(n.left)-nativeHeight(n.right) > 1 {
		if nativeHeight(n.left.left) < nativeHeight(n.left.right) {
			n.left = o.rotateLeft(o.own(n.left))
		}
		return o.rotateRight(n)
	}
	if nativeHeight(n.right)-nativeHeight(n.left) > 1 {
		if nativeHeight(n.right.right) < nativeHeight(n.right.left) {
			n.right = o.rotateRight(o.own(n.right))
		}
		return o.rotateLeft(n)
	}
	nativeFixHeight(n)
	return n
}
func (o *nativeTreeOwner) put(n *nativeNode, key string, value []byte) *nativeNode {
	if !o.prepareMutation() {
		return nativePut(n, key, value)
	}
	return o.putPrivate(n, key, value)
}
func (o *nativeTreeOwner) putPrivate(n *nativeNode, key string, value []byte) *nativeNode {
	if n == nil {
		return o.stamp(nativeMake(key, value, nil, nil))
	}
	n = o.own(n)
	if key < n.key {
		n.left = o.putPrivate(n.left, key, value)
	} else if key > n.key {
		n.right = o.putPrivate(n.right, key, value)
	} else {
		n.key, n.value = key, value
		return n
	}
	return o.balance(n)
}
func (o *nativeTreeOwner) delete(n *nativeNode, key string) *nativeNode {
	if !o.prepareMutation() {
		return nativeDelete(n, key)
	}
	return o.deletePrivate(n, key)
}
func (o *nativeTreeOwner) deletePrivate(n *nativeNode, key string) *nativeNode {
	if n == nil {
		return nil
	}
	if key == n.key {
		if n.left == nil {
			return n.right
		}
		if n.right == nil {
			return n.left
		}
	}
	n = o.own(n)
	if key < n.key {
		n.left = o.deletePrivate(n.left, key)
	} else if key > n.key {
		n.right = o.deletePrivate(n.right, key)
	} else {
		next := n.right
		for next.left != nil {
			next = next.left
		}
		n.key, n.value = next.key, next.value
		n.right = o.deletePrivate(n.right, next.key)
	}
	return o.balance(n)
}
func nativeGet(n *nativeNode, key string) ([]byte, bool) {
	for n != nil {
		if key < n.key {
			n = n.left
		} else if key > n.key {
			n = n.right
		} else {
			return n.value, true
		}
	}
	return nil, false
}

type nativeIterator struct{ stack []*nativeNode }

func nativeSeek(root *nativeNode, lower string) nativeIterator {
	it := nativeIterator{stack: make([]*nativeNode, 0, nativeHeight(root))}
	for root != nil {
		if root.key >= lower {
			it.stack = append(it.stack, root)
			root = root.left
		} else {
			root = root.right
		}
	}
	return it
}
func (it *nativeIterator) next() *nativeNode {
	if len(it.stack) == 0 {
		return nil
	}
	last := len(it.stack) - 1
	n := it.stack[last]
	it.stack = it.stack[:last]
	for right := n.right; right != nil; right = right.left {
		it.stack = append(it.stack, right)
	}
	return n
}

func nativeBucketPrefix(bucket []byte) ([]byte, error) {
	if len(bucket) == 0 || len(bucket) > 65535 {
		return nil, errors.New("metadata bucket name must be 1..65535 bytes")
	}
	prefix := make([]byte, 2+len(bucket))
	binary.BigEndian.PutUint16(prefix[:2], uint16(len(bucket)))
	copy(prefix[2:], bucket)
	return prefix, nil
}
func nativeKey(bucket, key []byte) (string, error) {
	if len(key) == 0 || len(key) > nativeMaxKey {
		return "", errors.New("native metadata key must contain 1..1048576 bytes")
	}
	if len(bucket) == 0 || len(bucket) > 65535 {
		return "", errors.New("metadata bucket name must be 1..65535 bytes")
	}
	// Builder owns its buffer; String does not expose mutable bytes or copy it.
	var encoded strings.Builder
	encoded.Grow(2 + len(bucket) + len(key))
	encoded.WriteByte(byte(len(bucket) >> 8))
	encoded.WriteByte(byte(len(bucket)))
	encoded.Write(bucket)
	encoded.Write(key)
	return encoded.String(), nil
}

// nativeKeyBoundary validates the encoded key without copying its raw bytes.
// The returned offset separates the bucket from its nonempty logical key.
func nativeKeyBoundary(encoded string) (int, error) {
	if len(encoded) < 3 {
		return 0, errors.New("invalid native metadata key")
	}
	size := int(encoded[0])<<8 | int(encoded[1])
	end := 2 + size
	if size == 0 || end >= len(encoded) || len(encoded)-end > nativeMaxKey {
		return 0, errors.New("invalid native metadata bucket/key lengths")
	}
	return end, nil
}
func nativeSplitKey(encoded string) ([]byte, []byte, error) {
	end, err := nativeKeyBoundary(encoded)
	if err != nil {
		return nil, nil, err
	}
	b := []byte(encoded)
	return b[2:end], b[end:], nil
}

type nativeReadTx struct {
	root *nativeNode
	ctx  context.Context
}

func (tx nativeReadTx) Get(bucket, key []byte) ([]byte, error) {
	if tx.ctx != nil {
		if err := tx.ctx.Err(); err != nil {
			return nil, err
		}
	}
	encoded, err := nativeKey(bucket, key)
	if err != nil {
		return nil, err
	}
	value, ok := nativeGet(tx.root, encoded)
	if !ok {
		return nil, ErrNotFound
	}
	return bytes.Clone(value), nil
}
func (tx nativeReadTx) ForEach(bucket, prefix []byte, fn func([]byte, []byte) error) error {
	return tx.Range(bucket, prefix, nil, func(k, v []byte) (bool, error) { return true, fn(k, v) })
}
func (tx nativeReadTx) Range(bucket, prefix, after []byte, fn func([]byte, []byte) (bool, error)) error {
	base, err := nativeBucketPrefix(bucket)
	if err != nil {
		return err
	}
	start := prefix
	if bytes.Compare(after, prefix) > 0 {
		start = after
	}
	lower := make([]byte, len(base)+len(start))
	copy(lower, base)
	copy(lower[len(base):], start)
	baseString, prefixString, afterString := string(base), string(prefix), string(after)
	it := nativeSeek(tx.root, string(lower))
	var keyScratch, valueScratch []byte
	for n := it.next(); n != nil; n = it.next() {
		if tx.ctx != nil {
			if err := tx.ctx.Err(); err != nil {
				return err
			}
		}
		if !strings.HasPrefix(n.key, baseString) {
			break
		}
		key := n.key[len(base):]
		if !strings.HasPrefix(key, prefixString) {
			break
		}
		if len(after) > 0 && key <= afterString {
			continue
		}
		// Range arguments are borrowed for this callback only. Copy into this
		// invocation's reusable buffers so callback writes cannot alter the COW
		// tree; nested Range calls own distinct scratch storage. Get stays owned.
		keyScratch = append(keyScratch[:0], key...)
		valueScratch = append(valueScratch[:0], n.value...)
		more, err := fn(keyScratch, valueScratch)
		if err != nil {
			return err
		}
		if !more {
			return nil
		}
	}
	return nil
}

func (tx nativeReadTx) Buckets(fn func([]byte) error) error {
	it := nativeSeek(tx.root, "")
	for n := it.next(); n != nil; n = it.next() {
		if tx.ctx != nil {
			if err := tx.ctx.Err(); err != nil {
				return err
			}
		}
		bucket, _, err := nativeSplitKey(n.key)
		if err != nil {
			return err
		}
		if err := fn(bucket); err != nil {
			return err
		}
		prefix, _ := nativeBucketPrefix(bucket)
		next := nativePrefixEnd(prefix)
		if next == nil {
			break
		}
		it = nativeSeek(tx.root, string(next))
	}
	return nil
}
func nativePrefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		end[i]++
		if end[i] != 0 {
			return end[:i+1]
		}
	}
	return nil
}

type nativeMutation struct {
	key    string
	value  []byte
	remove bool
}
type nativeWriteTx struct {
	nativeReadTx
	owner nativeTreeOwner
	ops   []nativeMutation
	bytes int
}

func (tx *nativeWriteTx) treeOwner() *nativeTreeOwner {
	return &tx.owner
}

// Write-transaction iteration captures a snapshot before calling user code.
// The callbacks may write this same transaction or start nested iteration.
// Override all three methods: the embedded read-only ForEach calls its own
// Range directly, which would otherwise bypass this ownership boundary.
func (tx *nativeWriteTx) Range(bucket, prefix, after []byte, fn func([]byte, []byte) (bool, error)) error {
	read := tx.nativeReadTx
	tx.treeOwner().freeze()
	return read.Range(bucket, prefix, after, fn)
}
func (tx *nativeWriteTx) ForEach(bucket, prefix []byte, fn func([]byte, []byte) error) error {
	return tx.Range(bucket, prefix, nil, func(k, v []byte) (bool, error) { return true, fn(k, v) })
}
func (tx *nativeWriteTx) Buckets(fn func([]byte) error) error {
	read := tx.nativeReadTx
	tx.treeOwner().freeze()
	return read.Buckets(fn)
}

func (tx *nativeWriteTx) Put(bucket, key, value []byte) error {
	if tx.ctx != nil {
		if err := tx.ctx.Err(); err != nil {
			return err
		}
	}
	encoded, err := nativeKey(bucket, key)
	if err != nil {
		return err
	}
	if len(value) > nativeMaxValue {
		return errors.New("native metadata value exceeds 64 MiB")
	}
	if tx.bytes+13+len(encoded)+len(value) > nativeMaxPayload || len(tx.ops) >= nativeMaxOperations {
		return errors.New("native metadata transaction exceeds its size limit")
	}
	owned := bytes.Clone(value)
	tx.ops = append(tx.ops, nativeMutation{key: encoded, value: owned})
	tx.bytes += 13 + len(encoded) + len(value)
	tx.root = tx.treeOwner().put(tx.root, encoded, owned)
	return nil
}
func (tx *nativeWriteTx) Delete(bucket, key []byte) error {
	if tx.ctx != nil {
		if err := tx.ctx.Err(); err != nil {
			return err
		}
	}
	encoded, err := nativeKey(bucket, key)
	if err != nil {
		return err
	}
	if tx.bytes+13+len(encoded) > nativeMaxPayload || len(tx.ops) >= nativeMaxOperations {
		return errors.New("native metadata transaction exceeds its size limit")
	}
	tx.ops = append(tx.ops, nativeMutation{key: encoded, remove: true})
	tx.bytes += 13 + len(encoded)
	tx.root = tx.treeOwner().delete(tx.root, encoded)
	return nil
}

var _ RangeReadTx = nativeReadTx{}
var _ BucketReadTx = nativeReadTx{}
var _ Tx = (*nativeWriteTx)(nil)

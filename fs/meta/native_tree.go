package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
)

// An immutable AVL node belongs to every View which has captured its root.
// Writers copy only their search paths; no reader holds a lock during I/O.
type nativeNode struct {
	key         string
	value       []byte
	left, right *nativeNode
	height      int
}

func nativeHeight(n *nativeNode) int {
	if n == nil {
		return 0
	}
	return n.height
}
func nativeMake(key string, value []byte, left, right *nativeNode) *nativeNode {
	h := nativeHeight(left)
	if r := nativeHeight(right); r > h {
		h = r
	}
	return &nativeNode{key: key, value: value, left: left, right: right, height: h + 1}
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
	ops   []nativeMutation
	bytes int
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
	tx.root = nativePut(tx.root, encoded, owned)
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
	tx.root = nativeDelete(tx.root, encoded)
	return nil
}

var _ RangeReadTx = nativeReadTx{}
var _ BucketReadTx = nativeReadTx{}
var _ Tx = (*nativeWriteTx)(nil)

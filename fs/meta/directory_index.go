package meta

import "context"

// directoryNode is a Namespace-owned AVL index of one directory's names. It is
// independent of the persistent engine and only accessed while holding mu.
// Names borrow immutable dentry strings. Kind cannot change for a live inode;
// mutable attributes and manifests are never cached in the directory index.
type directoryNode struct {
	name        string
	inode       uint64
	left, right *directoryNode
	height      uint8
	kind        Kind
	// attr points at the Namespace-owned bounded inode view. It is shared by
	// hard-link aliases and updated while Namespace.mu is held; directory
	// readers therefore avoid a second snapshot map lookup without retaining
	// chunk or xattr payloads.
	attr *Entry
}

func directoryHeight(node *directoryNode) int {
	if node == nil {
		return 0
	}
	return int(node.height)
}

func directoryBalance(node *directoryNode) *directoryNode {
	left, right := directoryHeight(node.left), directoryHeight(node.right)
	node.height = uint8(1 + max(left, right))
	if left-right > 1 {
		if directoryHeight(node.left.left) < directoryHeight(node.left.right) {
			node.left = directoryRotateLeft(node.left)
		}
		return directoryRotateRight(node)
	}
	if right-left > 1 {
		if directoryHeight(node.right.right) < directoryHeight(node.right.left) {
			node.right = directoryRotateRight(node.right)
		}
		return directoryRotateLeft(node)
	}
	return node
}

func directoryRotateLeft(node *directoryNode) *directoryNode {
	root := node.right
	node.right, root.left = root.left, node
	node.height = uint8(1 + max(directoryHeight(node.left), directoryHeight(node.right)))
	root.height = uint8(1 + max(directoryHeight(root.left), directoryHeight(root.right)))
	return root
}

func directoryRotateRight(node *directoryNode) *directoryNode {
	root := node.left
	node.left, root.right = root.right, node
	node.height = uint8(1 + max(directoryHeight(node.left), directoryHeight(node.right)))
	root.height = uint8(1 + max(directoryHeight(root.left), directoryHeight(root.right)))
	return root
}

func directoryInsert(node *directoryNode, name string, inode uint64, kind Kind, attrs ...*Entry) *directoryNode {
	var attr *Entry
	if len(attrs) != 0 {
		attr = attrs[0]
	}
	if node == nil {
		return &directoryNode{name: name, inode: inode, kind: kind, height: 1, attr: attr}
	}
	switch {
	case name < node.name:
		node.left = directoryInsert(node.left, name, inode, kind, attr)
	case name > node.name:
		node.right = directoryInsert(node.right, name, inode, kind, attr)
	default:
		node.inode, node.kind, node.attr = inode, kind, attr
		return node
	}
	return directoryBalance(node)
}

func directoryDelete(node *directoryNode, name string) *directoryNode {
	if node == nil {
		return nil
	}
	switch {
	case name < node.name:
		node.left = directoryDelete(node.left, name)
	case name > node.name:
		node.right = directoryDelete(node.right, name)
	default:
		if node.left == nil {
			return node.right
		}
		if node.right == nil {
			return node.left
		}
		successor := node.right
		for successor.left != nil {
			successor = successor.left
		}
		node.name, node.inode, node.kind, node.attr = successor.name, successor.inode, successor.kind, successor.attr
		node.right = directoryDelete(node.right, successor.name)
	}
	return directoryBalance(node)
}

// directoryAfter seeks past an exclusive raw-byte name and visits at most the
// requested page. False stops traversal. AVL pruning bounds a page to
// O(log(directory entries) + page size), without an allocated name snapshot.
func directoryAfter(node *directoryNode, after string, visit func(string, uint64, Kind) bool) bool {
	// The AVL height is bounded by log2(directory size), so a fixed local
	// stack avoids recursive call frames while keeping the traversal allocation
	// free for the common bounded page path. 128 levels is above the maximum
	// height addressable by a uint64-sized node set.
	var stack [128]*directoryNode
	depth := 0
	for node != nil || depth != 0 {
		for node != nil {
			if node.name > after {
				stack[depth] = node
				depth++
				node = node.left
				continue
			}
			node = node.right
		}
		if depth == 0 {
			return true
		}
		depth--
		node = stack[depth]
		stack[depth] = nil
		if !visit(node.name, node.inode, node.kind) {
			return false
		}
		node = node.right
	}
	return true
}

func directoryNamesAfter(ctx context.Context, node *directoryNode, after string, limit, capacity int) ([]DirectoryItem, error) {
	var entries []DirectoryItem
	var stack [128]*directoryNode
	depth := 0
	for node != nil || depth != 0 {
		for node != nil {
			if node.name > after {
				stack[depth] = node
				depth++
				node = node.left
				continue
			}
			node = node.right
		}
		if depth == 0 {
			break
		}
		depth--
		node = stack[depth]
		stack[depth] = nil
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entries == nil {
			entries = make([]DirectoryItem, 0, capacity)
		}
		entries = append(entries, DirectoryItem{Inode: node.inode, Name: node.name, Kind: node.kind})
		if len(entries) == limit {
			return entries, nil
		}
		node = node.right
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

func buildDirectoryAttrs(snapshot Snapshot) map[uint64]*Entry {
	attrs := make(map[uint64]*Entry, len(snapshot.Entries))
	for inode, entry := range snapshot.Entries {
		entry.Chunks, entry.Xattrs = nil, nil
		attrs[inode] = &entry
	}
	return attrs
}

func buildDirectoryIndex(snapshot Snapshot, attrsByInode ...map[uint64]*Entry) map[uint64]*directoryNode {
	index := make(map[uint64]*directoryNode)
	var attrs map[uint64]*Entry
	if len(attrsByInode) != 0 {
		attrs = attrsByInode[0]
	}
	for _, dentry := range snapshotDentries(snapshot) {
		index[dentry.Parent] = directoryInsert(index[dentry.Parent], dentry.Name, dentry.Inode, snapshot.Entries[dentry.Inode].Kind, attrs[dentry.Inode])
	}
	return index
}

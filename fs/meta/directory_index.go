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

func directoryInsert(node *directoryNode, name string, inode uint64, kind Kind) *directoryNode {
	if node == nil {
		return &directoryNode{name: name, inode: inode, kind: kind, height: 1}
	}
	switch {
	case name < node.name:
		node.left = directoryInsert(node.left, name, inode, kind)
	case name > node.name:
		node.right = directoryInsert(node.right, name, inode, kind)
	default:
		node.inode, node.kind = inode, kind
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
		node.name, node.inode, node.kind = successor.name, successor.inode, successor.kind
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

func buildDirectoryIndex(snapshot Snapshot) map[uint64]*directoryNode {
	index := make(map[uint64]*directoryNode)
	for _, dentry := range snapshotDentries(snapshot) {
		index[dentry.Parent] = directoryInsert(index[dentry.Parent], dentry.Name, dentry.Inode, snapshot.Entries[dentry.Inode].Kind)
	}
	return index
}

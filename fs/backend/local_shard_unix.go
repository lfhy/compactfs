//go:build linux || darwin

package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// PruneEmptyShardLeaves 只移除指定分片下两个小写十六进制字符命名的空目录。
// 调用方须独占整个对象池，在操作完成前阻止向同一分片发布新的内容。
func (b *Local) PruneEmptyShardLeaves(ctx context.Context, parent string) (removed int, err error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	parts := strings.Split(parent, "/")
	// 仅支持当前固定块布局，新增格式必须重新验证目录所有权。
	if len(parts) != 3 || parts[0] != "chunks" || parts[1] != "xxh3-128" || !shardLeafName(parts[2]) {
		return 0, errors.New("invalid chunk shard parent")
	}
	if _, err := cleanKey(parent); err != nil {
		return 0, err
	}
	root, e := os.OpenRoot(b.Root)
	if e != nil {
		return 0, e
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	// 逐级拒绝符号链接，检查所有权后使用已经打开的父目录描述符。
	var rel string
	var st os.FileInfo
	for _, part := range parts {
		rel = filepath.Join(rel, part)
		st, e = root.Lstat(rel)
		if errors.Is(e, os.ErrNotExist) {
			return 0, nil
		}
		if e != nil {
			return 0, e
		}
		if !st.IsDir() {
			return 0, fmt.Errorf("unexpected local shard parent %q", rel)
		}
		// APFS 等卷可把不同大小写解析为同一目录。只有磁盘上的实际名称逐级
		// 匹配固定布局，才能将这个分片视为本实例的维护对象。
		match, readErr := hasExactShardName(ctx, root, filepath.Dir(rel), part)
		if readErr != nil || !match {
			return 0, readErr
		}
	}
	dir, e := root.Open(rel)
	if e != nil {
		return 0, e
	}
	defer func() {
		// 即使中途取消或失败，也要持久化已经完成的删除。
		if removed > 0 {
			err = errors.Join(err, dir.Sync())
		}
		err = errors.Join(err, dir.Close())
	}()
	pinned, e := dir.Stat()
	if e != nil {
		return 0, e
	}
	if !os.SameFile(st, pinned) {
		return 0, errors.New("changed local shard parent")
	}
	// 分片最多有 256 个合法子目录。只保存这些名字，遍历结束后才改变目录。
	names := make([]string, 0, 16)
	for {
		if e = ctx.Err(); e != nil {
			return 0, e
		}
		entries, readErr := dir.ReadDir(128)
		for _, entry := range entries {
			if entry.IsDir() && shardLeafName(entry.Name()) {
				names = append(names, entry.Name())
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return 0, readErr
		}
	}
	for _, name := range names {
		if e = ctx.Err(); e != nil {
			return removed, e
		}
		// AT_REMOVEDIR 只允许删除空目录，不能对同名文件或链接使用普通 Remove。
		e = unix.Unlinkat(int(dir.Fd()), name, unix.AT_REMOVEDIR)
		if errors.Is(e, unix.ENOTEMPTY) || errors.Is(e, unix.EEXIST) {
			continue
		}
		if e != nil && !errors.Is(e, os.ErrNotExist) {
			return removed, e
		}
		path := filepath.Join(b.Root, rel, name)
		b.directories.Delete(path)
		b.directorySyncs.Delete(path)
		if e == nil {
			removed++
		}
	}
	return removed, nil
}

// 只比较原始目录项名称，不对路径做大小写折叠。分批读取避免保留无关条目。
func hasExactShardName(ctx context.Context, root *os.Root, parent, name string) (found bool, err error) {
	d, err := root.Open(parent)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		names, e := d.Readdirnames(128)
		if e != nil && !errors.Is(e, io.EOF) {
			return false, e
		}
		for _, actual := range names {
			if actual == name {
				return true, nil
			}
		}
		if errors.Is(e, io.EOF) {
			return false, nil
		}
	}
}

func shardLeafName(name string) bool {
	if len(name) != 2 {
		return false
	}
	for i := 0; i < 2; i++ {
		b := name[i]
		if !(b >= '0' && b <= '9' || b >= 'a' && b <= 'f') {
			return false
		}
	}
	return true
}

# 未实现 xattr 的能力应答修复

完整基线的 `generic/020` 首次设置 `user.fish` 得到 ENODATA，随后属性用例继续执行并失败。FUSE 已明确拒绝 GET，但 SET/REMOVE 仍委托 go-fuse bridge；未实现回调的默认 ENOATTR 把“没有此属性”误当成“支持扩展属性”。上游 `_require_attrs` 因而错误放行。这是产品能力应答缺陷，原始 FAIL 保持不变。

[raw.go](../export/fuse/raw.go) 现在对尚未实现的 SetXAttr/RemoveXAttr 明确返回 ENOSYS，与既有 GetXAttr 一致。Linux 将此映射为 syscall 的 EOPNOTSUPP，并记住各操作不受支持。没有在 FUSE 中存值，不修改 core/meta、卷格式、RPC、备份或历史；持久 xattr 和 ACL 仍未实现，后续必须作为跨层能力独立完成。

验证基线为 `e4d4c42`。新回归先在旧产品上运行：raw SET 返回 61/ENODATA；bbolt 和 Pebble 各自新建卷的真实 Setxattr 同样失败。修后 FUSE 整包测试、整包 race 和两引擎定向真实挂载均通过。真实回归每卷仅3个空文件，核对普通 SET、XATTR_CREATE、XATTR_REPLACE、REMOVE、GET 均返回 EOPNOTSUPP，且 inode 三时间、大小、权限、链接和内容引用保持原样；所有自有挂载正常卸载后才关闭 core。

```bash
CGO_ENABLED=0 GOWORK=off go test ./export/fuse -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse -count=1
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off go test ./export/fuse \
  -run '^TestMountedUnsupportedXattrs$' -count=1 -timeout=30s
```

原始日志、源码摘要和命令见[验证记录](xfstests-xattr-capability-20261112.json)。本步未运行或修改上游测试、没有动既有 `/cpfs` 或完整基线的测试卷；正确拒绝不等于 xattr 用例通过，也不将这项功能验证解释为性能数据。

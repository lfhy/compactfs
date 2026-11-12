# 原子校验删除类型

FUSE 的 unlink/rmdir 直接发送一次共享 `Access.Unlink(ctx, parent, name, kind)`，
类型约束在实际删除目标时验证，不先用 Lookup 猜测稍后删除的 inode。

| UnlinkKind | 接受的目标 | 类型不符 |
| --- | --- | --- |
| `meta.UnlinkAny` | 文件或空目录，供 Afero Remove/RemoveAll 等通用操作 | 非空目录仍 ENOTEMPTY |
| `meta.UnlinkNonDirectory` | 所有非目录，包括 symlink、socket、FIFO 和设备 | EISDIR |
| `meta.UnlinkDirectory` | 空目录 | ENOTDIR；非空为 ENOTEMPTY |

未知值返回 EINVAL。core/meta 的旧调用方须显式选择类型；没有兼容性重载或
第二套删除实现。inode-only Remove 继续使用 canonical 名称和 Any。
blk 没有目录项删除 API，仍复用相同 core。

本地 core 在可能排空后台任务或记录 history 之前检查目标类型，Namespace
在持修改门禁并解析当前 dentry 后再次检查，随后才生成时间戳、接受事务和发布
RAM 索引。错误类型不得删除名字、生成孤儿或改变活动 inode/父目录属性。
原有 owner、最后链接、quota、raw pin、retained orphan 和最终回收路径继续使用。
history 的 preimage 本就独立先行提交；不承诺任意后续 I/O 失败都能回滚历史记录。

远端仍使用同一个签名 WebSocket `unlink` 方法，增加 `unlink_kind` 字段。
files 默认/命名空间协议为11/12，旧端显式拒绝。服务端验证参数并查询当前目标，
在检查租约或关闭零引用 DataFile 之前检查类型，最终调用同一 core 门禁。
这次必要的服务端查询保留；省掉的是 FUSE 另外发出的 Lookup RPC。
writer、命名空间和 authority Gate 继续生效，删除结果未知时不自动重放。

FUSE 的修改前失效、内核权限检查、普通写入接受、周期持久化和 fsync 边界保持
原状。减少一次查询不等于已经证明吞吐提升，更不代表整体达到 XFS。

功能、实际签名 RPC 计数、真实内核回归及原始失败见[验证记录](metadata-typed-unlink-validation-20261113.md)。

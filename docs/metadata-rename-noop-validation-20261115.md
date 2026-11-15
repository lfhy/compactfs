# 同 inode rename no-op 验证（2026-11-15）

`rename(old, new)` 在目标名字已经指向同一个 inode 时本来就是原子 no-op。Namespace 现在先检查这个目标，再创建 `WriteStamp`；因此 no-op 不再推进时间排序原子计数，也不生成 change journal 记录。普通 rename、`RENAME_NOREPLACE` 的 EEXIST 和 `RENAME_EXCHANGE` 仍走各自原路径。

独立 `MemoryEngine` 单线程基准（5 个 1 秒窗口）中，same-inode rename 为 369.7–373.2 ns/op，候选为 311.1–321.2 ns/op，约减少 16%；分配仍为 192 B/op、1 alloc/op。新增测试核对两个 dentry、inode 不变且 `writeSequence` 不前进。bbolt/Pebble direct/staging 的真实 FUSE hardlink/rename 回归通过；该优化只覆盖 no-op rename，不能外推普通 rename 吞吐或 XFS parity。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run '^TestRenameSameInodeNoopDoesNotAdvanceWriteSequence$' -count=1
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off go test ./export/fuse -run '^TestMountedHardlinks$' -count=1 -v
```

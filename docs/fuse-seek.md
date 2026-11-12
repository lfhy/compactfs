# FUSE 的 SEEK_DATA / SEEK_HOLE

FUSE 打开文件的 [Handle.Lseek](../export/fuse/handle.go) 使用该 `core.DataFile.Stat` 的当前大小，修复空文件和恰好 EOF 的 SEEK_HOLE 边界。完整 Bbolt 首轮 `generic/285` 发现 go-fuse v2.12.1 缺省实现允许 `offset == size`，因而空文件 `SEEK_HOLE(0)` 返回 0；本次通过本项目的 `FileLseeker` 接管应答。

当前使用文件系统允许的保守表示：文件逻辑范围全部视为 data，EOF 是唯一 hole。未分配的零区间也可返回 DATA；这不是精确物理 extent 或容量查询。

| 条件 | 结果 |
| --- | --- |
| `0 <= offset < size`，SEEK_DATA | 返回原 offset |
| `0 <= offset < size`，SEEK_HOLE | 返回 size |
| 两种操作的 `offset >= size`，包括空文件 offset=0 | ENXIO |
| FUSE offset 超过 MaxInt64，或传入其他 whence | EINVAL |
| 打开文件的 Stat 失败 | 使用现有请求错误映射；当前请求取消为 EINTR，健康请求遇后台取消为 EIO |

FUSE 内核负责普通 SEEK_SET/CUR/END 的文件位置；本回调只接受协议的 SEEK_DATA/SEEK_HOLE（数值3/4）请求。它不保存另一个偏移，不新增 FD，不 flush，也不遍历 chunk 引用。通过打开的 DataFile 取得属性，可以包含尚未提交的写入大小，并继续查询最后 unlink 后、或同名路径被替换后的旧 inode。远端同样走已有 DataFile.Stat 和服务端门禁；没有增加独立缓存或降低一致性。Afero 的普通 Seek 和 NBD 卷接口保持原有实现。

验证先在 `0990e93` 上增加 raw bridge 回归，bbolt/Pebble 都复现空文件 HOLE0 返回0；修复后覆盖空文件、EOF、EOF之外、逻辑零间隔、pending 写入、打开后 unlink/同名重建、再截为0、最大有符号偏移和错误映射。`TestMountedSeekEOFAndOpenUnlink` 用两引擎的新建自有挂载核对 Linux `lseek`，并卸载/join 后关闭底层 core。

```bash
CGO_ENABLED=0 GOWORK=off go test ./export/fuse -run '^TestSeek' -count=1
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off go test ./export/fuse \
  -run '^TestMountedSeekEOFAndOpenUnlink$' -count=1 -timeout=30s
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse \
  -run '^(TestSeekEOFThroughRawBridge|TestSeekUsesPendingAndUnlinkedOpenFile|TestSeekArgumentAndRequestErrors|TestMountedSeekEOFAndOpenUnlink)$' \
  -count=3 -timeout=30s
```

本次只验证自己的回调和真实内核边界；未运行上游285，也未修改首轮 FAIL 记录。上游结果须由主流程冻结新 helper 后独立复验。

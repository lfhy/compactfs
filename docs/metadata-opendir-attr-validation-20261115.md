# OpenDir 属性查询优化

## 变更

`export/fuse/raw.go` 的 wrapper 在成功调用 go-fuse bridge `OpenDir` 后仍需要一次 bridge `GETATTR` 来取得协议 NodeID 对应的 stable inode。目录句柄只需要该 inode 和目录类型；此前又调用 `Access.GetAttr`，重复读取同一属性。现在直接校验 bridge 属性的 inode/type 并构造有界句柄，bridge 的原始 OpenDir、GETATTR、retain/release 和错误清理由 go-fuse 保持负责。

这只减少本地 FUSE wrapper 的一次 metadata lookup。没有延长 TTL、跳过目录类型校验、改变 `..` 的动态父目录查询，也没有改变 fsync、FORGET 或远端确认边界。

## 验证

`TestRawOpenDirDoesNotRepeatAccessAttr` 用 Access wrapper 计数，成功 OpenDir 的属性访问固定为两次：Node.OpendirHandle 一次、bridge GETATTR 一次；wrapper 不再发起第三次查询。以下均通过：

- `GOWORK=off CGO_ENABLED=0 go test ./export/fuse`
- `GOWORK=off CGO_ENABLED=1 go test -race ./export/fuse`
- `COMPACTFS_TEST_FUSE=1 GOWORK=off CGO_ENABLED=1 go test ./export/fuse -run 'TestMounted(DirectoryNoGaps|DirectoryDotsAndRename|Hardlinks|OpenUnlinkAndDirectoryReplacement|ExclusiveMetadata)|TestRaw(OpenDir|ReadDir|Metadata)|TestRawOpenDirDoesNotRepeatAccessAttr' -count=1`

隔离真实挂载使用 native metadata、5000 个子目录、逐个 `os.Open`/`Close`：候选三轮为 155.343ms、153.968ms、152.160ms，基线为 155.244ms、163.101ms、153.858ms；中位数约 153.968ms 对 155.244ms，约 0.82%。raw OpenDir 微基准（三轮、3s）候选为 1586/1586/1582ns，基线为 1613/1592/1624ns；该微小差异只作为局部回归证据，不能外推为整体 XFS 提升。

同一轮 100k 大目录六轮遍历的总耗时候选 10.03s、基线 9.88s，说明该改动不影响当前大目录主路径；大目录瓶颈仍在逐项 FUSE 请求。宽集冷随机 stat profile 中 syscall/FUSE fd 往返和 go-fuse identity bookkeeping 占主要时间，见 [NodeID 筛选](metadata-nodeid-external-validation-20261115.md)及既有 profile 记录。

## 结论

该局部优化已采用，因为它删除了可证明重复的 Access 查询并通过真实语义回归；它不代表 CPFS 元数据已达到 XFS。下一阶段需要批量 lookup、io_uring 或兼容的 go-fuse 传输层改造，不能靠继续调整 core map 锁解释冷随机 stat 差距。

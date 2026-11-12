# 关闭文件的属性修改

`core.FileSystem.SetAttr` 对无 history、无 raw staging、没有共享数据句柄的普通文件，
直接调用 `Namespace.UpdateAttributes`。chmod、chown、utimens 及空属性请求不再临时
创建数据 Handle，也不重复查询 manifest。大小修改、已有句柄、history 和 staging
继续使用原来的 Open、操作锁、flush、错误检查与历史路径。

这里的“没有句柄”必须是 `openHandles[inode] == nil`。零引用但仍有 pending、active
或后台 jobs 的句柄不能走这条路径；它仍拥有尚未完成的数据和错误状态。

## 与首次打开排序

FileSystem 使用固定 4096 个 `sync.Mutex`，按 inode 取模选择门禁。它不增加逐 inode
缓存或锁表；当前实现每个 FileSystem 增加 32 KiB 锁存储。所有 Open 在原有
topology 读锁之前取得对应门禁，仅持有到类型检查和共享句柄注册完成。

关闭文件的属性修改在门禁内短暂取得 openMu，确认共享句柄完全不存在，立即释放
openMu，再执行属性事务并选择回复。门禁排除同时发生的首次 Open，因此不会漏掉
此前已存在的写入错误，也无需在接受修改后再借用句柄、重新 flush 或生成新的错误。
属性事务仍决定发布顺序；门禁没有改变同步确认边界。

发现已有句柄时，必须先释放门禁再调用原来的 Open。不得持门禁递归 Open，也不能
在持有 topology、Handle 操作锁或 Namespace 修改锁时反向取得门禁。
`Namespace.Modify` 的回调沿用原契约：只操作传入的独立 Entry，不重入 core 或
Namespace 的修改流程。产品内的回调不执行打开、数据 I/O 或引擎等待。

openMu 和 topologyMu 都不跨属性事务、队列等待或磁盘 I/O。相同门禁的其他 inode
Open 仍可能等待这次属性事务；这种碰撞是固定分片的代价，不能声称所有无关打开
均不受影响。GetAttr、Lookup、目录读取及不同分片的 Open 不取得该门禁。
已有句柄的数据操作也不新增此锁。

## 失败、所有权与导出

- 取消或引擎拒绝发生在接受之前，不发布属性；引擎已经接受后，取消不能制造新的
  失败。返回接受的属性值，不追加可失败的回复刷新。
- 原有句柄及其 raw buffer、后台任务、引用数和关闭责任保持不变。快速路径不借用
  这些资源，也不绕过非空句柄的 flush 错误检查。
- 最后 unlink 与属性修改仍由 Namespace 事务排序；快速路径不新建 owner、不复活
  已删除 inode。同步和重开验证与每次 API 接受分开。
- FUSE 经共享 Access.SetAttr 使用此路径；Afero 的未打开文件属性修改同样可达，
  已打开文件继续使用 DataFile.SetAttr。blk 没有 chmod/utimens 协议操作，其既有
  打开文件和截断流程保持原状。没有新增 CLI、TOML 或公共存储选项。

异步引擎仍在有界队列接受后发布 RAM；`SyncMetadata`、fsync 和关闭按原边界等待
持久化。这项优化不把 API 返回吞吐等同于逐文件 fsync 吞吐，也不代表整体达到 XFS。

回归入口为 [metadata_gate_test.go](../fs/core/metadata_gate_test.go)：三引擎覆盖拒绝、
接受前后取消、同 inode/同分片打开排序、无关读进展、refs0 后台任务、真实后端 EIO、
别名和显式时间、同步重开及最后 unlink 两种顺序。旧实现的“仍创建临时 Handle”
断言只证明路由差异，不作为旧版本语义错误的证据。实际内核的晚属性回复、目录和
mmap 缓存继续由 `export/fuse` 中的 opt-in 挂载测试验证；这些测试不代表完整 xfstests。

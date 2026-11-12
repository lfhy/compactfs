# 打开后删除与覆盖

删除或覆盖最后一个名字后，已有文件 FD 继续读写、截断、同步和查询同一 inode；链接数为 0。被删除/覆盖的打开目录仍能 fstat。新建同名文件得到独立 inode，旧写任务和最终回收都不会改动新目录项。最后前端 owner 与可变 RAM/raw 持久化任务结束后，才释放逻辑配额并退休 raw 引用；pin 仍须元数据持久屏障后解除。

`fs/meta` 的 `orphans` bucket 保存 inode 到最后绝对历史路径的映射。拓扑事务一起移除最后 dentry、保留 inode/chunks 并写 marker，RAM 同步发布 Nlink=0。无名 inode 不能再次 Link、按 canonical 名字删除/改名，或在其目录下创建/恢复新名字。`ReapOrphan` 只删除 inode/chunks/marker，旧名字可已被复用。schema v4 的最后 unlink/覆盖同事务更新父目录 mtime/ctime 和仍存活 inode 的 ctime；retained inode 保留 WriteStamp 顺序状态，旧任务不能回滚其 ctime，只有最终删除才回收该状态。历史 Path 不跟随已删除或复用的原 parent。

文件 owner 是 core 共享 Handle 的引用。目录或元数据 FD 通过可选 `core.InodeRetainer` 取得 `InodeReference`，关闭归还。FUSE/Afero 使用这套引用；raw FUSE 的分页包装不再取得第二个 owner。远端目录引用 ID 绑定 namespace/principal/session 与连接 generation，并与文件 handle 共用数量预算；会话关闭/过期释放引用。所有文件的最后远端 release 也实际归还 core 引用，后台 jobs 保留原 inode 到发布结束。

`File.Close` 清理失败保留文件 owner，可再次 Close；目录 owner 已释放后若清理失败，SyncMetadata/按需启动的单 reaper 重试。普通没有 orphan 的 Release 只检查 atomic 标志，不启动 goroutine。异步 Release 等待其 raw RAM persistence owner 消失后才回收；CloseLocal 已 seal 并等待 raw persistence。已持 raw FD 的不可变 backend 上传可在最终删除后继续完成，CAS 看到 ENOENT/不匹配即结束，未取得 FD 的旧任务重查引用后退出。无需为已无 owner 的删除等候后台编码，但 raw pin 仍经同一元数据屏障退休。Release 保留原确认边界，不能为回收引入逐 unlink fsync。

重开 runtime 时旧进程没有存活 owner。core 先恢复绑定原缓存的 history journal，再清理持久 orphan；错误模式/缓存仍拒绝启动。Snapshot、Export/Import、备份和已有引用扫描都保留 orphan 与其数据根，备份恢复后同样清无主 orphan。历史不可变版本继续存在并可按原路径恢复新 inode。

Raft Meta 只为 active leader 创建 namespaceServices/core。term 或 Activation 变化先撤下并关闭旧服务，再建立新 runtime；新 runtime 清理的 orphan 来自已失效会话，清理本身仍经 replica.Engine/authority。旧 FD 不承诺跨失效 term 延续，现有连接 generation/ESTALE 与 Gate 保持有效。FUSE 的 cwd/O_PATH 独立 inode 引用生命周期没有在本步扩展，不能由 035 通过推导完整 POSIX 兼容。

验证覆盖两种原生引擎、直接与 staging 路径、最后 unlink/覆盖、硬链接、名字复用、打开目录、配额、同步事务回滚及重试、Export/Inspect/跨引擎 Import/Save、backend/journal 历史和真实 SIGKILL 后 journal 恢复。受影响包的纯 Go 与 race 测试通过；真实 FUSE 回归包括打开删除后的读写/fstat 与目录覆盖后的旧 FD fstat。

独立上游 `generic/035` 在 bbolt 与 Pebble 均 PASS。证据分别在 `/data1/compactfs-orphan-2RS017/cpfs-xfstests-51nib3_z`、`/data1/compactfs-orphan-2RS017/cpfs-xfstests-hoyc018i`，helper SHA256 为 `7d2e15402c152ba5ab6ad4e581155deb66e988703e1abdc22ba459affb7e346c`，上游 revision 为 `d07dca72d2455f4ba8c660ad4c008541ccccb707`。该 helper 基于 `bd972af` 加本步 orphan 产品路径构建，后续 Afero 门禁及 RestoreEntry 对 orphan parent 的拒绝另由包测试验证。两次 helper 正常退出且自有挂载清空；没有改上游断言，没有访问现有 `/cpfs`，没有测吞吐。其余 xfstests 的原始失败/NOTRUN 仍以各自报告为准。

最终 schema v4 集成版本再次对原 `generic/035` 两引擎复验，均 PASS。bbolt 证据在 `/data1/compactfs-orphan-final-eBi1dRtS/cpfs-xfstests-43ebf1y0`，Pebble 在 `/data1/compactfs-orphan-final-eBi1dRtS/cpfs-xfstests-_x83hulb`；helper SHA256 为 `0723a6555d7b354b0bf00b95f68a26d22d273ca99991ee8c8296a4c87e4f5913`，基于 `c999b685d9a2889f4448ed481e107dc264291627` 加完整 orphan/时间顺序集成。新增两引擎 retained unlink/覆盖测试比较 RAM 与 native 的父时间、幸存 inode ctime、延迟写顺序及最终回收状态；完整受影响包 race 也通过。旧报告保留。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta ./fs/core ./fs/cluster/files ./export/...
CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./fs/core ./fs/cluster/files ./export/fuse ./export/afero
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off go test ./export/fuse \
  -run TestMountedOpenUnlinkAndDirectoryReplacement -count=1
```

# 远程文件服务

公开包 `github.com/lfhy/compactfs/fs/cluster/files` 的 `Client` 实现共享 `core.Access`，FUSE、Afero 和块导出使用同一接入方式。Meta 控制调用走 WebSocket，文件数据走 HTTP，直连读取仍校验编码表示和原文 XXH3；网络错误不自动重放修改。

现有节点控制 RPC 也传递 Unix 路径 socket/FIFO 的类型、路径与属性；创建、改属性、改名和删除沿用相同授权及元数据确认。它们没有 chunk 数据句柄或 HTTP 传输计划。远程 FUSE 上的通信端点仍由当前客户端主机内核拥有，限同主机同挂载视图，不跨主机转发；元数据复制、备份和恢复不保存连接、监听状态或 FIFO 消息。Afero 只查询和管理这些节点元数据，NBD 仍使用普通文件镜像。详见[使用边界](../../../docs/setup.md#unix-路径-socket-与-fifo)。

`Link` 为同一命名空间的非目录 inode 增加名字；`Unlink(parent,name)` 与 `RenameEntry(...)` 修改实际目录项。
所有名字共用服务端 inode/DataFile，属性包含 Nlink，写入不复制数据；这些操作需要 writer 权限并遵守 direct lease 门禁。
删除或覆盖打开文件的最后链接仍返回 EBUSY，非最后链接的移除保留其他名字与句柄。完整备份保留名字表，历史按路径恢复使用新 inode。

兼容的 `/v1/files/` HTTP 请求在用户门禁、排队和锁等待前绑定期限，取已验证 STS 到期时间与服务端 PlanTTL（默认 30 秒）的较早值。上传、下载和确认响应的 Flush 全程持有门禁；服务关闭、请求取消或超时会打断 socket 读写，释放所有权。写入结果未知时仍由调用方核对，客户端不会自动重放。

新客户端为 `direct.read` 和部分覆盖所需的 `direct.begin` 请求 `grant_format=2`。Meta 按相同文件版本、命名空间、卷、过期时间、Data 节点和磁盘 incarnation 分组，每张读取 STS 最多包含 256 个精确对象。128 个 CDC 叶子位于三个相同 Data 节点时，只签发三张票据。响应字典只保存每张票据一次，各叶子引用对应条目，避免反复复制整份授权对象列表。写入的 upload/attempt 票据继续逐次签发。

旧客户端未请求该格式时仍获得逐对象的 inline 票据；新客户端也接受旧服务端的 inline 响应。未知格式、越界字典引用或 Auth 失败均拒绝。反向代理需允许有界的多对象 STS 请求头，例如 Nginx 的 `large_client_header_buffers 4 64k`；TLS 继续由部署侧提供。

以下微基准使用 128 个唯一 CDC 叶子、RF3、热 bbolt placement 和真实 HMAC 票据。每次 issuer 调用人为等待 1ms；报告是控制计划生成开销、签票次数和响应大小，不代表跨机数据吞吐。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench '^BenchmarkDirectReadPlanIssuerRTT$' -benchtime=3x -count=3 -benchmem
```

## 条件命名发布

服务端在支持条件命名能力时于 `volume` 握手声明 `entry_versioning`。`Client.EntryVersion` 返回精确 dentry 的 opaque token；`RenameEntryCAS` 一次 RPC 同时比较已同步源和目标的 token，`UnlinkEntryCAS` 只删除观察到的目标。零目标 token 表示 create-if-absent，零源 token 非法。声明 `entry_path_versioning` 时，`RenameEntryPathCAS`/`UnlinkEntryPathCAS` 还发送 `path_guarded=true` 和最多 256 项 `ancestry`，让服务端在同一最终事务中核对实际 root-to-parent 目录链；Afero 采样后还会重新解析路径，祖先移动或替换不能把操作重定向到同一 inode 的新名称。

条件比较由服务端 core/meta 在最终 namespace 事务内完成，不由客户端先查后改拼接。冲突同时保留 `meta.ErrVersionConflict` 与 `ESTALE`；旧 peer 返回 `ENOTSUP`，重连不能降级基础或路径 capability。条件 mutation 的丢失回复结果未知，不能自动重放；调用方负责在 CAS 前持久化正文，并在需要时另行建立 metadata sync 边界。接口、ABA 边界、Afero 用法和测试见[条件命名发布](../../../docs/entry-version-cas.md)。

## 原子追加

从 `OpenData` 获取的远端 `core.DataFile` 可断言为 `core.AtomicAppender`；`Append(ctx, payload)` 返回 Meta 分配的起始 offset 和已确认字节数。一次请求最多握手的 MaxIO（默认 4 MiB），还受单计划窗口/叶子与 RPC 控制消息上限约束。它使用 direct Data 协议，支持 Data direct 与 Gateway proxy 两种路由。旧 Meta 或未配置 RF3 Store 的服务明确拒绝非空追加。

同 inode 的计划按权威 EOF 依次授予。旧内容和新窗口在 Data 完成不可变写入后，Meta 用一次完整版本 CAS 发布连续映射与新长度。失败上传和未生效计划不会预先占据 EOF；过期或旧会话也不能再通过 metadata 提交。丢失提交回复时结果可能未知，应使用业务记录 ID 查询状态，不要无条件重放。此能力不改变普通 WriteAt 的逐窗口确认。

Linux 远端 FUSE 将每个带 `O_APPEND` 的 WRITE 请求交给同一能力，并处理打开后的 `F_SETFL`。一个更大的应用 write 可能被内核拆成多个请求；FUSE WRITE 回复不携带 Meta 分配的 offset，存在其他追加者时不要把内核当前 FD 游标当成全局追加回执。Native 和 Afero 可获取本次确认的位置。如果最终提交 RPC 返回错误，Native 可用 `errors.Is(err, core.ErrAppendOutcomeUnknown)` 判断需按记录身份复核。

## 同文件定位写入

如需向同一文件并行写独立区域，先由应用按所需长度 `Truncate`，然后由不同 writer 向已分配范围做 `WriteAt`。逻辑窗口以卷的 `ChunkSize` 划分；不同写入落在同一窗口时仍按计划轮流执行。其他范围的上传不阻塞本窗口，提交比较当前 EOF 与目标窗口旧引用，保留其他 writer 已发布的窗口。扩长文件、截断或追加会等待冲突窗口；普通跨窗口写可以部分成功。见[双进程前后对照](../../../docs/multiwriter-window-validation.md)。

## 持久 Writer Lease

固定 chunk 的 CPU `raw` 单叶不需要为预探测做编码或硬件 lookahead，客户端直接进入 `direct.prepare`；后者仍通过 placement Store 的权威查找返回已有 canonical Ref，或在未命中时保留容量并签发三副本写票。`fpga-raw`、压缩和多叶 CDC 继续在上传前探测。RF3、publish、metadata CAS、writer lease admission 和同步边界不变，对比方法与边界见[记录](../../../docs/direct-raw-write-preprobe-20261123.md)。

严格 Meta 的 direct 写计划先在同一加权 Authority 中持久登记半开字节范围、writer/session/handle、epoch、fence generation 和到期时间，之后才签发上传与提交路径。独立窗口可并行，同一窗口、扩长、追加、截断和其他整 inode 操作互斥。`direct.commit` 的 lease 检查与 namespace chunk 映射在同一 Authority prepare/admission 边界内完成；新 Meta 激活先 FenceAll。旧 token、伪造 fence、过期、撤销或重放迟到请求不能发布映射。严格服务缺少 lease manager 时拒绝启动。完整恢复通过 WAL 重放 lease domain，不使用伪造 watermark。验证与当前缺口见[报告](../../../docs/multiwriter-lease-validation.md)。

支持持久 lease 的服务在 `volume` 握手返回 `writer_renew`。计划在到期一半时由客户端发送 `direct.renew`，携带原 lease ID、epoch 和 fence；Meta 只对当前 handle/session/文件精确续租，旧 epoch 或伪造 fence 返回 `ESTALE`。`epoch` 是 writerlease domain 的全局事件序号，其他 Writer 的 Acquire/Renew/Revoke 可使其跳跃；客户端只要求同一 lease 的新 epoch 严格前进、fence 不变且新期限有效，不能假设恰为 `+1`。续租先持久提交新 epoch，再更新本地提交期限并重签该窗口不可变前像的读取 STS。下一个 `direct.prepare` 使用新期限签发上传票据；最终 `direct.commit` 仍由更新后的 durable token 在同一 Authority 提交边界复核。旧服务不声明该能力，新客户端不会发送未知 mutation。

同一服务还可声明 `writer_renew_objects`。客户端在 `direct.prepare` 已创建上传对象、但三个 RF3 PUT 尚未全部完成时，可通过独立的不可重放 `direct.renew_object` 重签这张尚未发布的写票。请求只指定当前 lease 和 ObjectID；服务端在持久 Renew 前核对对象仍属于原计划、Ref 与 descriptor 一致、未发布且 placement reservation 尚未过期，并复用原 upload/attempt 与节点范围。新票到期时间不超过 durable lease 与 reservation 的较早值；任一张票签发失败时返回整体失败，但已提交的新 lease epoch 会保留，旧 epoch 随即失效。该调用不撤销已经在途的 bearer PUT，也不能替代最终 `direct.commit` admission；它只为后续 PUT 或显式重试提供重新签名的票据。

# 远端 file.close* 等锁取消与关闭生命周期

此前 `file.close`、`file.close_local` 和 `file.release` 在 `Server.handle` 的通用状态路径中持有 `s.mu`，随后直接等待共享文件的 `f.mu`。当一个已准入的 `getattr`/`file.stat` 正在执行 core `Stat` 时，关闭请求不仅忽略自己的 context，还会让同一 namespace 内其他 inode 的控制请求一起等待。兼容 HTTP 写计划最终取文件锁时也有相似的全局状态锁覆盖，但不在本次修改范围。

本修复把三个句柄关闭方法路由到独立 `handleFileClose`：

1. 在短 `s.mu` 临界区中校验服务状态、session principal、handle/principal/session，并记录首次准入的 session epoch 与共享文件指针。
2. 以既有 `s.mu -> f.mu` 锁序尝试获取共享文件锁；失败时释放 `s.mu`，只等待 context 或短暂重试。
3. 每次重试重新校验 session epoch、handle 和文件身份。session 关闭、失败重试换代或 handle 被其他关闭消费后，旧等待者返回 `EBADF`，不能执行第二次关闭或错误地扣减 `refs`。
4. 取得两把锁后保持原有语义：末句柄执行 `Close`/`CloseLocal`/`Release`，非末句柄执行对应 `Sync`/`Flush`；core 成功后才撤销 lease、删除 plan/handle 并扣减引用，失败则保留全部所有权供客户端重试。
5. context 在两把锁取得后、core 调用前再次检查。若取消先发生，句柄不被消费；若 core 已开始且不响应 context，结果仍可能不确定，调用方不得把超时解释为未提交。

关闭后的零引用 rename/unlink 清理仍保留原状态锁路径，取得两把锁后的 core 操作可能不响应 context；`Quiesce` 已改为短锁 mutation barrier，排空已准入写入后逐文件 Sync，不再持 `s.mu` 等待 `f.mu`，等锁可取消（见[Quiesce barrier](server-quiesce-barrier-20261124.md)）。`core.File.Close*` 在取得两把服务锁后自身也可能等待 core 操作锁。本次不把“等待服务端文件锁可取消”扩大成“整个关闭过程可强制中断”；`session.close` 的会话级边界已由[会话关闭](server-session-close-wait-20261124.md)另行处理。

## 验证

`TestCloseWaitRealRPCCancellationAndOtherInode` 使用真实 HTTP/WebSocket 服务、core、Local backend 和持久重开，分别覆盖三个关闭方法。测试只注入一个阻塞的 `Stat`：

- 关闭 RPC 到达后，另一个 inode 的 `getattr` 必须在 2 秒内完成；
- 取消关闭客户端后，服务端 handler 必须退出，文件、句柄和 `refs` 必须保留；
- 使用同一句柄重试关闭必须成功；
- 完整正文在关闭、fixture 关闭和同目录重开后逐字节一致。

修复前同一真实 RPC 测试在 3.06 秒报 `close waiter did not release state lock after admission`。修复后普通目标测试通过。确定性生命周期矩阵继续覆盖最后/非最后关闭、注入 EIO、失败保留与重试；`TestWaitingHandleOperationCannotSurviveSessionClose` 已扩展到三个 close 方法，验证等待者不能跨 session epoch 成功。

2026-11-24 本机环境为 Linux 6.12.0-211.73.1.el10_2.x86_64、Go 1.26.0 linux/amd64。命令使用 CPU 95、`nice -n 19`、`-p=1`；测试期间没有运行正式性能基准，但这仍是共享主机，不是隔离性能样本。

```text
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 go test -p=1 ./fs/cluster/files -count=1 -timeout=120s
ok github.com/lfhy/compactfs/fs/cluster/files 7.996s

CGO_ENABLED=1 GOWORK=off GOMAXPROCS=2 go test -race -p=1 ./fs/cluster/files -count=1 -timeout=180s
ok github.com/lfhy/compactfs/fs/cluster/files 25.524s

CGO_ENABLED=0 GOWORK=off GOMAXPROCS=1 go vet ./fs/cluster/files
PASS

CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 go build -trimpath -o /tmp/compactfs-close-review .
PASS
```

该回归不覆盖真实多节点网络分区、旧 Writer 竞争、物理掉电或正式吞吐；`session.close` 的取消与全局状态锁边界已由后续独立提交处理，但仍不覆盖这些外部故障。

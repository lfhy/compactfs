# 兼容 HTTP 写计划的进程内代次（2026-11-23）

此前，同一文件的兼容 HTTP 写入可以先取得计划、暂停 body，再让另一个客户端完成 direct 写入，最后在 direct lease 已释放后提交旧 body，覆盖较新的结果。检查活动 lease 不能识别这个顺序。

现在每个 `sharedFile` 的写计划保存一个进程内代次；只有同一文件的 `direct.begin` 或 `direct.append` 成功建立本地 lease 时才更换代次。`write.plan` 在签票前捕获它，发布前核对；HTTP 写入完整验证 body 后，在两次状态准入处核对，并在取得文件锁之前持有状态锁。因而被更新的代次既不能发布迟到的旧计划，也不能让未完成的旧 body 在新 lease 已释放或过期后写入。处理不同文件、direct 读和未成功建立的 lease 不更换代次。若 HTTP 已先取得文件锁，则先执行该写入，再允许 direct lease 继续，保持实际操作顺序。

被发现过期的未完成计划以 HTTP 410 拒绝，并只在注册表仍指向同一个计划时回收其配额；未再请求的旧计划仍受期限/关闭清理和 `MaxPlans` 上限约束。已完成但因取消而未被 consume 的计划保留原结果以便重试 ACK，不重新写入。这只覆盖该特定保留情形；并非所有丢失响应均可重试或恰好一次。客户端现在把 HTTP 410 映射为 `errors.Join(syscall.ESTALE, ...)`，令上层把它当作已撤销的陈旧写而不是已提交结果；仍不会自动重试，也不能据此宣称跨 leader 持久 fencing。

这不是跨进程、跨 leader 或跨重启的持久 fencing：代次驻留在文件服务进程内，只对成功建立的 direct lease 转动，普通兼容 HTTP 写、truncate 等操作不更换它。兼容 HTTP 的后台写回及其最终元数据提交没有继承本次请求的持久 writer lease admission；在该边界接通持久权威检查或严格模式 fail closed 之前，不得宣称旧 Writer 的全局 fencing 完成。未改变卷格式、存储副本、接口协议版本或已确认的同步等级。

## 验证

`fs/cluster/files` 的测试覆盖 direct 写/append 完成、lease abort/过期、签票中和第二次 Gate 中发生的代次更替、不同文件与失败 lease 不误失效、read plan 不受影响，以及完成但未 consume 的 ACK 重放；受控 max-plans 测试检查 410 释放配额、不同注册对象不被误删。大多数协议 fixture 使用真实 loopback HTTP/WebSocket 和进程内 Data，不能作为多节点故障证据。

负控将更新后的 `transfer_fence_order_test.go` 单独叠加到未修改的 `ea6d9be` 隔离 clone：`TestHTTPWritePlanRechecksDirectLeaseAfterPartialBody` 的 `released-before-body-completes` 子用例确实失败，旧请求返回 HTTP 200；同一测试在本步候选中通过。这是可复现的协议顺序缺陷，不代表旧版已确认的跨 leader 场景。

`TestHTTPWriteEpochRejectsOldHalfUploadAfterProcessWriter` 使用真实独立 writer 子进程与公开客户端 API：父进程的文件服务、单 Meta 和三个 loopback Data 分别使用持久 Bolt/Local 路径；旧 HTTP 请求在服务器开始读取 body 后暂停，子进程完成 direct 写与 backend Sync，并检查三个 Data 的 PUT 增量；续传旧 body 返回 410，检查新数据，再正常关闭、重开磁盘服务并经 RPC 完整读回。2026-11-23 以 `CGO_ENABLED=0 GOWORK=off go test -p=1 ./fs/cluster/files -run '^TestHTTPWriteEpochRejectsOldHalfUploadAfterProcessWriter$' -count=5` 五次通过；完整 `CGO_ENABLED=1 GOWORK=off go test -p=1 -race ./fs/cluster/files -count=1` 通过（24.179s）。测试与 100k evidence 在同一宿主并行，不是性能数据。该用例的 Meta/Data 服务均由父进程承载，正常关闭不是 SIGKILL、网络分区或物理掉电，也不证明三 Meta 共识。

为避免混入工作区其他未提交改动，在 `ea6d9be` 的隔离 clone 仅叠加本步 Go 文件后，执行 `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=4 go test -p=2 ./...`、`go vet -p=1 ./...` 和 `go build -trimpath -o bin/compactfs .` 均通过；全仓测试的临时目录通过私有 mount namespace 绑定到短路径，测试完成后卸载成功。目标协议测试以 `-count=3` 在同一 clone 通过，完整 files race 在同一 clone 再次通过（24.361s）；工作区与隔离 clone 的七个本步 Go 文件逐个 `cmp` 一致。完整测试期间其他测试与 benchmark 共享宿主，不作为吞吐对照。

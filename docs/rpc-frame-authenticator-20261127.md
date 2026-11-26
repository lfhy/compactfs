# RPC per-loop HMAC reuse (2026-11-27)

RPC 小帧认证现在复用每个连接方向独占的 HMAC 和有界 scratch。512B 微基准的签名分配从 10 次/1552B 降至 1 次/64B，验签从 9 次/1456B 降至 0 次/0B。真实三对写入诊断却是混合结果：c1 中位吞吐 +2.10%，c8 −1.71%；没有整体或稳定吞吐收益，正式旧/current 写入差距仍未闭合。

## 实现与确认边界

- [frame_authenticator.go](../fs/cluster/frame_authenticator.go) 新增私有 `frameAuthenticator`；[rpc.go](../fs/cluster/rpc.go) 仅在 server reader、`runWriter`、client reader 三处接入。reader/writer、不同连接和凭据不共享 keyed state，无全局 pool 或 credential cache。
- 每个 RPC frame 仍 Reset 并计算原 15 项长度前缀输入。原 `frameMAC/signFrame/validFrame` 及 append helpers 字节保持，握手沿用原入口。签名字符串独立拥有，旧帧不会随复用 digest 改变。
- retained scratch 按**完整 MAC 输入**限制到 64KiB，包含 token、error 和 framing。更大输入流式计算；循环退出后释放对象引用，不承诺密钥内存清零。每连接方向的 HMAC 构造及首帧 scratch 分配仍存在。
- 原 MAC、sequence、connection/cluster/node 身份、有效期、deadline、frame/resource 上限均保留。现有身份仍是握手 snapshot；没有新增立即凭据撤销机制。没有新增公开/分布式接口、wire/CLI/TOML、依赖或卷格式；FUSE/Afero/NBD 经原 core/files/RPC 接线，无新存储选项。quorum、真实 native Sync、RF3 和 Lease/Fencing 确认边界不变。

## 验证

初始冻结功能以 `ea53bcd` 为基线，18 个定向 target 的普通/race 均通过。独立旧字节 oracle 覆盖连续 small→large→small、空/错误/Unicode、数字边界、全部 signed fields 篡改、密钥/方向隔离、坏签名后下一次合法验签及完整输入容量边界。真实 loopback WebSocket 覆盖两个不同密钥连接、并发乱序响应、取消及迟到完成、大帧、旧 codec 与新端双向互通、服务器/客户端坏签名拒绝，以及已连接身份到期后 fresh sequence 的正确签名也被拒绝。

精确负控把新验签改为恒真时，两端坏签名测试失败；移除 Reset 时连续旧字节 oracle 失败。恢复后通过。它们是同宿主测试和原 codec 互通证据，不是跨机或已发布旧/新二进制滚动部署资格。

原主树 affected/full 已通过，七包 race 在旧 HashiCorp 三进程 fixture 预选端口关闭后 child bind 遇到 EADDRINUSE。原日志保留，占用者未记录；RPC source 全量 park 后先独立提交 [5267369 listener handoff](hashicorp-listener-handoff-20261127.md)。原 product/AB v1 准备均为零 build/零 timed case，随后双方重绑同一新基线，RPC 四个 Go 文件逐字节恢复。

最终主树与独立 product harness 的递归 Go/module 输入 1373 项、production 719 项相同（去掉嵌套 go.mod/go.sum 为 1371/717）；每个 gate 期间不变。

| 最终门禁 | Wall 秒 | 结果 |
| --- | ---: | --- |
| affected `./fs/cluster -count=1` | 2.492 | PASS |
| `go test ./...` | 48.494 | 54 包 PASS，43 cached |
| 八包 `go test -race` | 62.968 | PASS |
| `go vet ./...` | 1.267 | PASS |
| `go build -trimpath -o bin/compactfs .` | 3.419 | PASS |
| 三 weighted Meta/三 RF3 Data 产品普通/实际 race | 13.963 / 39.137 | PASS |
| 三 HashiCorp Meta/三 RF3 Data netns 产品普通/实际 race | 16.849 / 25.863 | PASS，非 SKIP |

产品 gate 包括既有 snapshot/隔离/多数派丢失/paused writer/native admission/恢复路径，使用真实纯 Go 或 race 产品与对应 harness；自有进程、网络、端口及 mount 引用清理通过。411 份产品证据逐项复核。

## 固定工作量微基准

最终基线为 `5267369` 加本功能，`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster -run '^$' -bench '^BenchmarkFrameAuthenticatorFixedWork$' -benchtime=1000x -count=1 -benchmem`，12 case 共 12,000 次。每 case 的 HMAC 构造、首帧及 scratch warmup 在计时外，默认测试 GOMAXPROCS=96；它与下方 GOMAXPROCS=2 的产品诊断分开。

| payload | 操作 | 分配次数 old→reuse | B/op old→reuse | ns/op old→reuse |
| --- | --- | ---: | ---: | ---: |
| 512B | sign | 10→1 | 1552→64 | 1854→1212 |
| 512B | verify | 9→0 | 1456→0 | 1809→1160 |
| 65536B | sign | 10→12 | 74384→248 | 73573→58298 |
| 65536B | verify | 9→11 | 74288→184 | 73889→58630 |
| 262144B | sign | 39→12 | 1008→248 | 230271→230649 |
| 262144B | verify | 38→11 | 912→184 | 230855→229413 |

65536B payload 加字段/framing 超过完整输入上限，走 streaming，分配**次数增加**而字节明显下降。262144B 的 CPU 时间近似不变。单轮固定 micro 数字不证明稳定 CPU 或端到端收益。

## 三对真实写入诊断

预声明顺序 base1/candidate1/base2/candidate2/base3/candidate3，每 case 在 fresh cluster 做 400×c1 再 400×c8：256B raw、新文件、固定最大 1MiB chunk、逐次 `CreateData→WriteAt→Sync(true)→Close`、RF3。实际有效 body 为 256B，没有补齐到 1MiB。Meta 权重 1/1/1、priority 100/80/60，单 voter Auth 1/100，三 Data 和 Gateway。仅候选的两份生产 Go 与对照不同；A/B base/candidate 递归输入为1370/1371，候选省略两份新测试，仅719项生产投影与 main/product 相同；SDK 及 imported producer 均绑定实际 source/ELF。CGO=0、GOWORK=off、GOMAXPROCS=2、GOGC=200、缓存不清、保留用户负载；worker 计时窗口没有其他 task-owned Go/test/product 活动。

| case | c1 ops/s | c8 ops/s |
| --- | ---: | ---: |
| base1 | 101.638 | 130.216 |
| candidate1 | 102.502 | 126.557 |
| base2 | 101.707 | 131.015 |
| candidate2 | 103.839 | 128.781 |
| base3 | 104.138 | 132.645 |
| candidate3 | 104.444 | 130.575 |
| baseline median | 101.707 | 131.015 |
| candidate median | 103.839 | 128.781 |
| median change | +2.10% | −1.71% |

吞吐分母为实际 worker timed interval 的 union；每 case 启动/构建/清理的约 18–21 秒不是分母。三样本/侧、共享宿主不提供稳定增益或置信区间，不与其他 commit 的百分比叠加。4800 measured writes、5184 setup-only records，总计 9984，0 失败、156 次完整读回。独立首轮审计 1540 checks/928 artifacts PASS，未修改或重跑该 auditor；根再次重哈 928 份并复算中位数。根补核首次把 `PASS` 误写成小写期望而在读取证据前失败；保留脚本/失败说明后修正，未改产品、数据或冻结 auditor。

六 case 均在每次前后绑定 source/module/producer/脚本/ELF/build-info，共 12 guard；候选 ELF 与实际纯 Go 产品一致。每 case 每个 Data 的最终 1600 paths/bytes 相同，合计 28800 个物理文件；每 case 8 个 owned PID/starttime/PGID 与 8 个声明端口最终无残留。RF3 历史 stage 只保存 producer checkpoint 的 count/method，没有全量历史 path lists；最终独立读回不能提升为逐 ACK receipt、所有 mapping 覆盖或物理掉电保证。SDK flags 从绑定 producer 源码重建，没有新增独立 subprocess transcript；读回数字是受绑定 worker 的校验 counters。

## 选点依据与未闭合项

选点前在 clean `ea53bcd` 独立执行热写 profile（10000 写/0失败）与 strace（2000 写/0失败），合计 303 完整读回；69 份诊断证据复核。20 秒 Meta leader CPU 中旧 frameMAC 占 3.81%/4.76%，allocation traffic 占 11.34%/9.40%（c1/c8）。bbolt Update/页面解析与 JSON 仍占明显份额；profile 中的 ReadInode 是 bbolt `ReadInodeFromPage`，不是 CompactFS 全 inode 读取。没有据此发现普通成功路径逐文件扫描所有已完成文件，也未据源码发现正常 proposal/read quorum 的固定 heartbeat 等待。

这批 profile 的 12 captures 有 9 个严格包含于 worker 区间；c8 三个开始早 1.38–6.28ms，全部在区间内结束，严格包含资格为 **INCOMPLETE**。它们仍可作披露前导的诊断，不能改写成完整包含 PASS。allocation delta 是带 GC 可见性滞后的分配流量，不是 live RAM/泄漏或准确 bytes/op。strace 观察 22988 个完成的 fsync/fdatasync、0 非零返回，合计观察 syscall duration 0.992835s/约10s窗口；首调用早 0.295ms，ptrace 扰动且线程区间可重叠，不能当成 wall fraction、全写路径因果或除以整轮2000操作得到每次次数。没有 capture 区间完成操作计数或 SDK 子阶段延迟。

本步只证明小帧稳态分配下降，主要吞吐差距仍在。下一步处理已确认的 namespace `Server.mu→f.mu` 锁内 direct.begin/publish_commit 长路径，先独立拆 begin，并保留 provisional ownership、mutation/quiesce pin、持久 Lease Acquire 与最终重验；尚无该锁的耗时占比或预期收益实测。真正 group commit、全局 dirty/staging/history 退役、完整生产迁移 rollout、RAID/EC 在线故障及重建写入、跨物理机与物理掉电继续未完成。

[完整机器可读结果](rpc-frame-authenticator-20261127.json)包含各轮、命令、日志与 source SHA。私有主索引 69 references，SHA-256 `58fcdf7a6a5c40051ee401765a6f104492e09ad06f6b0fef8637c900aa23c3e7`，分别绑定 928 份 AB、411 份产品及 69 份诊断证据；这些嵌套计数不作为无重复总数相加。所有测试/数据位于 disk4 隔离目录，未触碰 `/data1`、用户服务或另一个 Authority worktree；未 push/部署。

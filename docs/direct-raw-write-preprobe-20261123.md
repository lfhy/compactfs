# Direct 固定 raw 单叶写入跳过预探测

## 结论与范围

本步只优化 fixed chunk、codec 恰为 CPU `raw`、单叶子的 direct 写路径。
客户端不再在该叶子上传前发送 `direct.lookup`，改由已有的
`direct.prepare` 在 placement Store 的权威事务内完成去重判断。

这不会改变 RF3 上传、receipt 校验、placement publication、metadata CAS、
durable writer lease/admission 或任何 sync 边界，也不改变 wire、卷格式和
公开 API。`fpga-raw`、压缩 codec 和 CDC 多叶仍保留预探测，以免失去在本地
编码/硬件提交前跳过工作的能力。

## 源码根因

4 KiB 写的主路径是：`File.WriteAt` -> `direct.begin` -> 内容探测 ->
`direct.prepare` -> 三路 RF3 Data PUT -> `direct.publish` ->
`direct.commit` -> core metadata Sync。对 fixed CPU raw 单叶，内容探测之后
不会压缩或做硬件编码，而 `Store.Prepare` 本身已执行内容键查找：命中时返回
canonical `Existing` Ref，未命中时创建 reservation 与三副本票据。因此 fresh
raw 写上的 `direct.lookup` 是重复的 Store 查找和一次控制 RPC。

更主要的吞吐限制仍是文件服务 `Server.handle` 在几乎全部控制 RPC 期间持有
单个 `s.mu`，并在持有时进入 Raft/Store/Sync 路径。本步只移除该锁路径上一段
可证明多余的查找，不改变全局串行化模型。

## 语义等价

- fresh 对象：旧路径 `direct.lookup` miss 后调用 `direct.prepare`；新路径直接
  `direct.prepare`。两者都由后者创建同一个 reservation 和三副本 grants。
- 已有对象：旧路径在 `direct.lookup` 内调用 `Store.Prepare` 并取得 canonical
  `Existing` Ref；新路径的 `direct.prepare` 执行同一查询并返回同一 Ref，不再
  PUT 或 publish。
- 同租约重试/追加：`Store.Prepare` 读取已发布 placement record；未发布对象
  在两条路径中都不会被当作去重命中。
- 跨 codec 去重：`prepareObject` 按 raw hash/size 选择已有 canonical 表示，
  因此 `raw` 写仍可复用此前 `gzip` 等已经持久化的对象。
- Lease、fencing、容量：两层仍在相同 lease/handle/session 前置检查后执行；
  reservation 和容量检查仍在 `Store.Prepare` 内；最终 `direct.commit` 的
  durable token admission 未改。失败仍走原有 abort/release 路径。
- 错误边界：非法 descriptor/ref 由 `direct.prepare` 原有校验拒绝；不存在
  跳过 RF3、receipt、publish 或 metadata 同步的新分支。

## 同数据集前后对比

环境：AlmaLinux 10.2，Linux 6.12.0-211.73.1.el10_2.x86_64，Intel Xeon Gold
6336Y，Go 1.26.0，`CGO_ENABLED=0`。测试为 `fs/cluster/files` 内真实
httptest HTTP、三路 Data server、bbolt metadata/placement 的进程内协议夹具；
不是三节点集群或正式 benchmark。

数据集：每轮固定一个 raw 文件，分别以 1 KiB 和 4 KiB 在 chunk 边界写入，
每次内容唯一，每次都完成 begin、prepare、三路 RF3 PUT、publish、commit。
参数 `GOMAXPROCS=1`、`nice -n 19`、`-cpu=1`、`-benchtime=1s`、`-count=3`，
候选/基线各交错运行两轮。绝对数字受同机 disk4 串行 cache 双挂载任务影响，
这里仅用于同数据集相对比较。

```bash
GOMAXPROCS=1 nice -n 19 env CGO_ENABLED=0 GOWORK=off \
  go test ./fs/cluster/files -run '^$' -bench '^BenchmarkDirectFixedRawWriteMiss$' \
  -benchmem -benchtime=1s -count=3 -cpu=1
```

基线测量在同一个 detached worktree、同一 benchmark 测试和数据集上，仅把
`uploadWindow` 恢复为旧的无条件预探测实现；ABBA 两轮后恢复候选实现。

| payload | 基线 median | 候选 median | 延迟变化 | 吞吐变化 | allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | 2.977 ms (335.9 op/s) | 2.867 ms (348.8 op/s) | -3.71% | +3.85% | 3553 -> 3262.5 |
| 4 KiB | 2.930 ms (341.3 op/s) | 2.796 ms (357.6 op/s) | -4.57% | +4.79% | 3568 -> 3275 |

分配数下降约 8.2%，与少一次控制帧、JSON/base64 编解码及 placement 查找一致。
这不是端到端集群吞吐结论；c=1/c=32 的正式同数据集复测仍待无其他重负载时执行。

## 验证

- `go test ./fs/cluster/files -count=1`：通过。
- 目标 race：raw 预探测、raw 去重、完整覆盖、失败容量释放等用例通过。
- 新测试使用独立 RPC observer 证明 fresh fixed raw 写 `direct.lookup=0`、
  `direct.prepare=1`、`direct.publish=1`、`direct.commit=1`；相同 raw 内容
  第二次写 `direct.lookup=0`、`direct.prepare=1`、`direct.publish=0`，且
  Data PUT/GET 为零、canonical Ref 与物理存储不变。
- `fpga-raw`、`gzip`、raw CDC 多叶的预探测仍被表驱动测试锁定。
- 按本轮的串行负载限制，没有运行全仓 `go test ./...`、三节点集群、FUSE/RAID
  或正式 benchmark；`fs/chunk`、`fs/cluster/placement` 回归、目标包 `vet` 和
  `CGO_ENABLED=0` 完整二进制构建通过。

## 仍需实测

正式 c=1/2/4/8/16/32 的三 Meta/RF3 集群对比未在本步运行。预计该改动减少每个
fresh raw 写的一份 `direct.lookup` 控制 RPC 和 placement 读取，但 c>1 的主要
扩展瓶颈仍是 `Server.handle` 的 `s.mu` 串行区。下一项应测量并把全局锁覆盖范围
拆到会话/文件/lease 级，同时保留当前 commit admission 与同步边界。

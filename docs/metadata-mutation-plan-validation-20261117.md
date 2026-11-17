# 命名修改一次事务候选验证

`fs/core` 为关闭句柄、无 staging、无 history 且没有 metadata 引用的普通本地卷增加了 `MutationPlan` 快路径。它在 `topologyMu` 内证明没有需要保留的 owner，再让 `fs/meta` 在一次 namespace mutation 锁内完成 dentry 校验和提交；打开句柄、目录引用、history、staging 或失败重试继续走原有 drain/retry 路径。入口保留了先读打开句柄计数的拒绝检查，避免活跃句柄场景为尝试快路径争用拓扑锁。

实现覆盖按名称 unlink、canonical/path rename、rename flags 和 inode-only remove。`Retain=true` 的 retained API 也统一走同一计划接口，避免两套校验逻辑。

## 真实 A/B

基线为提交 `fb00b60`，候选为 `ede0a3f`；两套二进制均为纯 Go，均使用独立新卷、同一 `/data1` XFS、`codec=none`、`cache=none`、`writeback=false`、`kernel_metadata_cache=false` 和标准 `/dev/fuse`。每套卷按 CREATE、RENAME、UNLINK 各三轮，单线程和 16 worker，各 3000 操作；计时不包含准备文件和 fsync。

中位吞吐（ops/s）如下：

| 操作 | 基线 1 | 候选 1 | 基线 16 | 候选 16 |
| --- | ---: | ---: | ---: | ---: |
| CREATE | 13,647 | 14,097 | 36,480 | 36,513 |
| RENAME | 13,720 | 14,352 | 27,442 | 24,177 |
| UNLINK | 28,736 | 24,080 | 37,244 | 33,129 |

候选没有形成稳定的端到端吞吐收益，RENAME/UNLINK 的差异还受到 FUSE 调度和 bbolt 异步提交波动影响。因此本次改动只记录为语义和重复查找减少的候选，不宣称超过 XFS，也不改变默认配置。后续性能验收需要交错运行、多轮置信区间以及与同盘 XFS 的同数据集对照。

作为同一 helper 的原生 XFS 参照，另在 `/data1` 的独立目录运行了相同三轮、三种动作和 worker 数：CREATE P1/P16 中位 `79,460/90,120` ops/s，RENAME `101,326/815,038` ops/s，UNLINK `110,136/57,885` ops/s。候选相对这些 XFS 中位数约为 CREATE `17.7%/40.5%`、RENAME `14.2%/3.0%`、UNLINK `21.9%/57.2%`（P1/P16）；这是同盘、无 fsync 的 API 粗测，尤其 XFS 并发 rename/unlink 受目录锁和调度影响较大，不能替代交错正式矩阵。

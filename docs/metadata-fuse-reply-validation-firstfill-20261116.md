# READDIRPLUS 回复校验的首次填充对照（2026-11-16）

本轮重新构建回复结束时按连续相同 stamp 合并 `validReply` 的候选，直接测量它影响的首次 READDIRPLUS 填充。[前一次测量](metadata-fuse-reply-validation-screen-20261116.md)误用了基线 ELF，且测量热窗口没有相关请求，不能提供采用或拒绝依据。本轮是独立重建的候选，不与旧候选 ELF 绑定。

基线与候选都来自 `82d78e1`，统一使用 `CGO_ENABLED=0 GOWORK=off go build -trimpath -buildvcs=false`。候选仅改变 `export/fuse/raw.go`，额外的临时测试覆盖跨页 epoch 变化、两次枚举后 FORGET 引用回收和 wire 指针清除；普通 `export/fuse` 测试通过。回复内借用的指针在 defer 校验后逐项清除，不跨回复保留有效性结果；fallback `lookupWithCache` 仍立即校验。

[证据目录](/data1/compactfs-reply-coalesce-fresh-hn_s8zy5)保存两边源码清单、[补丁](/data1/compactfs-reply-coalesce-fresh-hn_s8zy5/candidate-diff.patch)、临时测试、构建命令、环境和 ELF。基线 SHA-256 为 `e5bf5d49f460c13fe031164e62aa0b98349396d0001ec4e25e7ccbad23499401`，候选为 `41e7c0ba6efc3e2a0e79a70e1d9233bda452da9c018339b8e82815d2194f3623`。本轮没有生产源码改动。

测试在现有 Linux 6.12 主机的 `/data1` XFS 上复用归属标记已核对的测试卷，目标为同一 100,000 空文件目录。bbolt、raw/4MiB、本地 worker、默认 PLUS、256 项目录页和独占内核元数据缓存保持一致，关闭 writeback/history/backup。每个 action 和每个二进制都 fresh 挂载，先验要求计时内 READDIRPLUS 大于 4,000；不做完整预热、不清全机缓存。底层磁盘/宿主页缓存是热的，启动加载排除在计时外；helper 的时间包含 open、遍历、名字去重/完整性校验、可选 Info 和 close。CPU 沿用现有亲和范围，未独占 CPU。

6 轮按 AB/BA 交错，每种操作各 6 对、合计 24 个样本。每格恰好完成 100,000 项、`errors=0`，PLUS 为 4,169–4,171，LOOKUP 为 2、GETATTR 增量为 0；前后队列/raw pending 和相关错误均为零。fresh 代际由 24 个独立 daemon PID、实时 ELF 哈希、初始 PLUS/LOOKUP 为零以及正常卸载/进程退出核对，不能以可被 Linux 重用的 mount ID 判定。

| 首次遍历 | 基线中位（项/s） | 候选中位（项/s） | 配对变化中位 | 候选胜出 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 275,640 | 274,890 | −0.24% | 3/6 |
| `readdir-stat` | 207,375 | 211,788 | +0.34% | 3/6 |

配对中位按每轮候选/基线计算，不能用表中两列中位数之比替代。原始 [report.json](/data1/compactfs-reply-coalesce-fresh-hn_s8zy5/report.json) 保留 `completed=false`：24 格结束后，runner 的汇总要求两边所有协议计数完全相同，因 PLUS 相差最多两次而失败。未改写原始报告或重跑负载；[只读审计汇总](/data1/compactfs-reply-coalesce-fresh-hn_s8zy5/audited-summary.json)按原始 24 格复算，区分完成的测量矩阵与失败的额外断言。未采 opcode trace，不能将 PLUS 差异确定归因于 EOF 或重试。

候选没有稳定的端到端收益，**不采用，也不追加筛选轮次**。这不是冷盘或 XFS parity 测试；没有运行该重建候选的 race、真实内核 coherence 回归或完整 xfstests，不能将普通测试扩大为完整兼容性结论。24 次自有挂载均正常退出，无自有残留；生产 `/cpfs` 挂载和两份生产文件哈希前后相同。

# `090bc4a` Multi-Writer pprof 诊断

> 状态：真实隔离 smoke 的 pprof 采集完成，12/12 个 profile 完整且 benchmark 返回
> `success=true`。这是一份热点诊断，不是性能资格，也不是优化前后 A/B 结论。

## 结论

本次诊断绑定 clean commit `090bc4a` 和 `/root/compactfs/bin/compactfs`。运行了 33
个 smoke stage；`seed-smoke-meta` 为 1,000 次操作、539.350 ops/s，`seed-smoke-data`
为 1,000 次操作、120.941 ops/s，全部 stage 的 failures 为 0。采样会扰动延迟，以上
数值只用于说明采样覆盖范围，不能与历史资格结果比较。

Meta CPU profile（5 秒窗口，6.93 秒 sampled CPU）显示主要成本仍在确认边界本身：

| 栈 | cumulative/flat 观察 | 解释 |
| --- | ---: | --- |
| `internal/runtime/syscall/linux.Syscall6` | flat 0.93 s / 13.42% | 网络和持久化系统调用的合计样本，不能单独归因 |
| `bbolt.(*DB).Update` | cumulative 0.78 s / 11.26% | 每次 Authority/Raft durable 更新 |
| `bbolt.(*Tx).Commit` | cumulative 0.55 s / 7.94% | bbolt 提交及其同步路径 |
| `raft.(*Node).tryCommitPendingLocked` | cumulative 0.29 s / 4.18% | `fdatasync` 仍在确认路径内 |
| RPC `readFrame`/`writeFrame` | cumulative 0.66/0.73 s | WebSocket/RPC 帧读写和 JSON 编解码 |
| `authority.(*Authority).applyWeighted` | cumulative 0.62 s / 8.95% | JSON 校验、WAL/FSM 应用和本地状态更新 |
| 后台 GC/调度 | `gcBgMarkWorker` cumulative 1.26 s | 采样重叠，不能与业务栈相加 |

Data profile 只有 0.51 秒 sampled CPU；`Syscall6` flat 0.22 秒（43.14%），样本量不
足以选择 Data 单一热点。mutex/block profile 均为 0 samples；采集器没有启用运行期
争用采样率，因此不能推出“没有争用”。

## 证据

原始目录保留在 `/srv/compactfs-xfs/disk4/compactfs-pprof-24i7klll`，没有使用
`/data1`：

| 工件 | SHA-256 |
| --- | --- |
| `manifest.json` | `f08981da83b429cf5bedf31bc02aa3cc891cffac12922e44dab5b3e84d16b186` |
| `benchmark-report.json` | `11846ea0f93cb361d2441c0568de1748f21103f9b6735787e8c953bfb91557d3` |
| `benchmark-summary.json` | `bcb92883e96e2bc3850c7b014bb336cead237abd11c850777e9201cff0d0a132` |
| `meta-1-cpu.pprof` | `d660e056a3983a0949fcff46ccd495962da5e71539f1a5bc2e0005de203a8d3b` |
| `data-1-cpu.pprof` | `b74d732590dbef9ec0da69211e02e37c930988caedf24db34aa08506c989bab3` |

采集命令为：

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/profile-multiwriter.py \
  --profile smoke --work-root /srv/compactfs-xfs/disk4 \
  --evidence-root /srv/compactfs-xfs/disk4 --min-free-gib 1 \
  --cpu-seconds 5 --cpu-trigger first-data-write --targets leader \
  --stage-timeout 300 --max-total-hours 0.5
```

wrapper manifest 记录 `complete=true`、12/12 capture 完整、benchmark exit code 0，
并明确 `diagnostic_only=true`、`performance_qualification=false`。

## 优化边界

当前没有从这份单轮采样中得到可以安全合入的通用微优化。`fdatasync`、Raft quorum、
Apply、RF3 和 RPC 是确认即持久语义的一部分；跳过 Sync/quorum、缓存未复核的 WAL 或
把多个写入隐式合并，都会改变确认边界或故障恢复语义。下一轮优化必须先有真实三进程
基线、明确 A/B 阈值和失败证据，再单独提交；本诊断不把任何局部栈或采样比例写成提速
结论。

HashiCorp Authority 的 engine 接线、FSM/snapshot/member identity 和 mTLS 已有同宿主
证据；生产切换当前仍被 weighted→HashiCorp 多成员 WAL/native 转换与 operator
drain/fence 阻塞。本记录不扩大这些边界。

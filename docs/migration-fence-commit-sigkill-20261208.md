# v3 fence+hold+evidence 的提交边界 SIGKILL（2026-12-08）

## 结论（测试已加入）

新增真实子进程回归 `TestMigrationFenceEvidenceCommitSIGKILLRecoversExactHold`：一个 weight=1
的 weighted Authority 在独立 OS 进程里提交 v3 `install fence + hold token + owner evidence`
命令，随后被父进程 `SIGKILL`；父进程用自己的进程打开同一目录，只依赖 durable bytes 恢复
精确的 fence、operation 与 byte-identical evidence。

覆盖两个边界：

| 阶段 | 子进程行为 | 重启后要求 |
| --- | --- | --- |
| `before-command` | 写边界后挂起，尚未调用命令 | 无 fence、无 hold、无 evidence；同身份的新命令必须成功 |
| `after-commit` | 命令返回后写边界并挂起，父进程从未收到任何确认 | fence/operation/evidence 与边界记录逐字节一致；同 token 重试成功且不替换原 proof |

“after-commit” 的语义是：v3 命令在子进程内部已经返回（Raft 已应用并落盘），但**没有任何确认
离开该进程**——父进程只看到子进程写下的边界文件，随后 SIGKILL。恢复端是另一个进程，且
**不启动 Raft、不重新选主**：fenced runtime 按设计保持 inactive，读取与幂等重试只走 durable
record。这证明“提交后响应丢失”不再依赖活跃 serving generation 或内存状态。

重试时还会再提交一次携带**不同采样**的 evidence；durable record 必须保留最初 barrier 的
proof，后一次样本不得覆盖。

## 为什么不是更强/更弱的声明

- 不是物理掉电：`SIGKILL` 之后内核页缓存仍在，只是进程状态消失；
- 不是多 voter quorum：fixture 是单 voter，因此验证的是本地 WAL/FSM 的提交边界，不是多数派；
- 不是跨机：同一宿主、同一文件系统；
- 没有新增生产故障注入点，也没有修改任何生产语义或格式。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority/ \
  -run TestMigrationFenceEvidenceCommitSIGKILLRecoversExactHold -count=3
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority/ \
  -run TestMigrationFenceEvidenceCommitSIGKILLRecoversExactHold -count=1
```

两个阶段 normal 3 轮与 race 均 PASS（整组 < 1s/轮）。全量 test/vet/pure build 见提交前门禁。

## 仍未闭合

- `install+hold+evidence` 之后的 target stop→quarantine→End 完整真实生命周期；
- 多 voter 多数派在提交边界同时崩溃的组合；
- 跨物理机、物理掉电与正式性能资格。


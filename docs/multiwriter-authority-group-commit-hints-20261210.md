# Authority group-commit domain hints and once-only prepare（2026-12-10）

## 发现

在 `21e66011` 的当前 HEAD 上，用真实产品 ELF 跑 10k `writepath`、8 个独立 writer、
`--authority-group-commit-window=250us` 时，第 1,280 个文件后所有 writer 失败：

```
create-with-lease prepare called more than once: input/output error
fused create returned no usable handle
fused create/prepare retained no handle
```

失败不是磁盘、RF3 或 lease 超时。`PrepareDomainBatchFunc` 的契约明确写着
**at most once**、Authority 永不重试 prepare；但 group-commit collector 在
`transactBatchMany` 对第二个共享 domain 的 caller 返回
`ErrGroupCommitDomainConflict` 后，`groupCommitter.submit` 用同一个 prepare
函数重跑单 caller range。create+lease 的 prepare 已经完成
`Namespace` 预留、`Bind(sequence)` 和 writerlease 计划，闭包里的 one-shot
守卫因此拒绝第二次调用，最终被包装成 indeterminate/EIO。

该缺陷只在 group commit 产品接线后暴露；默认关闭时不会触发。它证明旧的
“冲突后在本地重试”不能用在同一 domain、且 prepare 带一次性预留的调用者上。

## 修复

1. **Authority 新增显式 domain hint API**
   `Authority.TransactBatchHinted(ctx, domains, prepare)` 与
   `TransactBatchWithPostCommitProofHinted`。`domains` 是调用者声明的
   **保守超集**，必须在 prepare 前给出。
2. `transactBatchMany` 在调用 prepare 之前检查 hint 与已预留 domain：
   已冲突的 caller 直接得到 `ErrGroupCommitDomainConflict`，prepare 从未执行。
3. prepare 后仍校验该 caller 的每条命令 domain 都在 hint 中；未声明即确定失败，
   不进入提案。hint 可以多于实际命令，因此 placement+namespace+writerlease
   这类由 extender 决定的命令集也能安全预声明。
4. **无 hint 的旧 `TransactBatch` 不再自动重试 prepare**。发生共享 domain
   冲突时向调用者返回确定的 `ErrGroupCommitDomainConflict`，遵守 at-most-once
   契约；需要跨 caller 合并的一次性 prepare 必须使用 hinted API。
5. 产品接线：
   - `create_data_with_lease` / batch 通过
     `CreateLeaseBatchHinted(ctx, []string{"namespace", writerlease.Domain}, prepare)`。
   - `registerPlacement` 的 placement publish/proof 通过
     `[]string{"placement", "namespace", writerlease.Domain}` 的保守 hint。
   - 旧的 `CreateLeaseBatch`、`TransactBatch` API 与测试 fixture 保持兼容。

确认点、journal entry、`DomainApplied`、Apply/Sync、RF3、Lease/Fencing/CAS
均未改变；只是把“冲突发现”从 prepare 之后提前到 prepare 之前。group commit
仍默认关闭。

## 测试

- `TestGroupCommitRetriesSharedDomainInOwnRange` 改用 hinted API，并要求
  prepare 恰好一次。
- 新增 `TestGroupCommitUnhintedConflictDoesNotRetryPrepare`：两个无 hint、
  同 domain 的 caller，后者得到确定冲突，prepare 调用次数为 1。
- 新增 `TestTransactBatchHintedRejectsUndeclaredDomain`：未声明 domain 的
  plan 不进入提案。
- 既有 group commit 合并、失败隔离、排队取消测试全部通过。
- `fs/cluster/files` 的 create+lease 相关测试 `26.025s` 通过；
  `cmd/server` flag 测试通过。

## 真实产品复验（诊断，不构成正式性能资格）

- 源码是修复中的 dirty tree，使用 `--allow-dirty-source`，因此该报告
  **不是 clean-HEAD 证据**，只用于证明缺陷消失。
- ELF SHA-256：`fe906703034e2f055f7f7cdab0cd3fbbdaffad16c2a916aac85977d46aeb85c1`。
- 10,000 files × 8 writers，4 KiB，`window=250us callers=8`：
  wall `85.321s`、`117.204 files/s`、p50 `54,790us`、p99 `101,228us`，
  `10,000/10,000` durable_closed、0 failures、全量读回、RF3 20,000 个后端对象
  三方 SHA-256 一致。
- 同一矩阵 clean baseline（`21e66011`，group commit off）为 `128.842 files/s`、
  p50 `48,652us`；本诊断 lane 更慢，不能声称 group commit 有吞吐收益。
- 工作根：
  `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-52y_g7si`。

同宿主 loopback，不是跨机、掉电、24h 或正式性能证据。

## clean HEAD 同 ELF off/on 配对（`d56ca461`）

两次运行都从干净 `d56ca461` 构建，各用一个新的隔离根、同一 10,000 files × 4 KiB
矩阵，唯一配置差异是 Meta 的 `--authority-group-commit-window`：

| lane | c | wall | files/s | p50 | p99 | durable_closed |
|---|---:|---:|---:|---:|---:|---:|
| off | 1 | 128.4598s | 77.845 | 8,861us | 12,165us | 10,000 |
| off | 8 | 76.6882s | 130.398 | 47,698us | 88,125us | 10,000 |
| on 250us | 1 | 150.4934s | 66.448 | 11,238us | 14,538us | 10,000 |
| on 250us | 8 | 84.2963s | 118.629 | 53,715us | 99,243us | 10,000 |

- 两 lane 均 `success=true`、0 failures、全量读回、RF3 40,000 个后端对象三方
  SHA-256 一致，无 `create-with-lease prepare called more than once`。
- off c8/off c1 = `1.675x`；on 相对 off：c1 `-14.6%`、c8 `-9.0%`。
- 结论：hints 修复解决了真实正确性缺陷，但 250us group commit 在本矩阵仍是
  净负收益；默认保持关闭，不为了吞吐改默认。移动端同宿主 loopback，不是
  100k/1M、32 writer 尾延迟、跨机、掉电或正式性能资格。
- 报告：off `r5hc9yoc/report.json` SHA-256
  `70832b934bf98941908ad08e9a1fff9da44f5e39b0c84c59ff2e68aceb39be5d`；
  on `7ncpzn64/report.json` SHA-256
  `dd64183ccbf3ba2e8317cbfd69423278dbbeb668715f71c57e423457de144546`。
  根目录均在 `/srv/compactfs-xfs/disk4/`。


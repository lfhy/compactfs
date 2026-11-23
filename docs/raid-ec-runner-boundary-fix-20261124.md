# RAID/EC Multi-Writer 矩阵失败窗口断言修正（2026-11-24）

## 问题

Current-HEAD 八布局矩阵在 RAID1 `commit_boundary_test` 中止。失败不是产品把
分叉记录当成可读，而是 runner 在成员仍缺失时提前断言“divergence 必须
unavailable”：

1. 主成员已发布新 live commit record，但写请求因另一成员缺失而失败；
2. runner 临时移走第二成员，此时只剩主记录可读；
3. 产品按 degraded-read 规则读取该唯一可比较副本，返回已发布的新 payload；
4. runner 在 `finally` 恢复第二成员之前就要求
   `ErrArrayRecordDivergence`，因此错误失败。

恢复第二成员后，两份完整 live record 都可见，`Get`/`Repair` 才按 fail-closed
规则返回 `ErrArrayUnavailable` + `ErrArrayRecordDivergence`。

## 修正

`scripts/verify-arrays-multiwriter.py` 的写失败边界测试改为两阶段：

1. 成员缺失时，断言 degraded `Get` 精确返回主记录的新 payload；
2. `finally` 恢复成员后，断言分叉 `Get` 与 `Repair` fail closed；
3. 保留显式 `authorize-record` 选择和统一记录，再验证最终 payload；
4. 将“成员缺失时未确认 payload 可见”作为独立观测字段写入矩阵，不误标为
   post-restore fail-closed 结果；
5. 结束输出改为真实 `matrix/report.json` 路径。

这修正的是测试时序和证据标签。它没有把未确认写当作成功，也没有改变产品
读取算法。成员缺失时暴露未确认 record 是否符合目标安全语义，仍需独立产品
决策；若要禁止这种可见性，需要 generation/epoch fencing，而不是再改测试
顺序。

## 验证

单元回归：

```text
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-arrays-multiwriter_test.py
Ran 7 tests
OK
```

审计代理在修正前的 `a34cbf8` 产品二进制上使用同一临时断言修正，八布局
矩阵得到 `matrix_validation.ok=true`，零失败：

- diagnostic run 1 report SHA-256
  `b7aa30d31a1d5a04ddf7ebc33d3ed6ba8cedebdf06393e938566ce79a2b84a1e`
- diagnostic repeat report SHA-256
  `0044d52d40c6afba0e53f5ec59e4936435cc77b093e342d01abb3bec5b93dfc5`

这些是诊断证据，不是本提交后的正式 acceptance run；必须在 clean 提交上重新
构建并重跑后才可更新验收状态。

# RAID/EC 分片已上传后的成员 EIO：无可见 commit record 与重试恢复（2026-12-08）

## 范围（scope）

新增单元测试 `TestArrayPartUploadEIOLeavesNoCommitAndRetries`
（`fs/backend/array_partial_upload_test.go`）。它补齐上一份
`array-member-device-ioerror-20261208.md` 明确留下的窗口：故障不再发生在成员的
首次写侧访问，而是在同一 stripe 的其余成员已经成功写入不可变分片之后、primary
commit record 发布之前。

覆盖 `raid1/5/6/10/50/60/ec`。

## 实现方式

- 每个成员仍是真实的 `backend.Local` 目录，不是 Memory。
- 一个测试专用 `ImmutablePutter` 包装层只对指定成员、只对 `/parts/`（排除
  `/locks/`）的 `PutImmutable` 注入 `syscall.EIO`。
- 被注入的成员会等待 `width-1` 个兄弟成员报告成功写入分片后才返回 EIO；因此
  断言成立时确实存在已落盘的部分分片，然后才失败。
- 故障清除后，用完全相同的 payload 重试同一 `PutImmutable`；重试路径需要
  `ErrExists` → 读回并校验已存在分片，再补齐缺失分片、发布 record。

## 实测

```bash
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/mw-verify-20261208 \
go test ./fs/backend -run '^TestArrayPartUploadEIOLeavesNoCommitAndRetries$' \
  -count=3 -v -timeout 120s
```

结果：`-count=3` 全部 PASS，整组 0.33s（单轮约 0.10–0.12s），7/7 子测试通过。

每个布局断言：

1. 写入返回 `ErrArrayUnavailable` 且包装 `syscall.EIO`；
2. 注入点确实被到达；
3. 所有选中成员的 `objects/<hash>` commit record 都是 `ErrNotFound`；
4. 逻辑 `Stat`/`Get` 都是 `ErrNotFound`，部分分片不构成可见对象；
5. 已落盘兄弟分片数正好是 `width-1`；
6. 清除故障后同一写入成功，`Get` 与重新打开阵列的读回逐字节一致；
7. 每个选中成员都有新的 commit record，临时目录无泄漏。

## 边界

- 这是**确定性故障注入 + 真实 Local 成员目录**证据，不是物理盘、控制器或真实
  内核 EIO；真实块设备首次访问 EIO 已由 device-mapper 测试覆盖，两者互补。
- 仍未覆盖：commit record 已发布但其余副本复制失败后的回滚语义（现有 Memory
  `failRecords` 测试覆盖 fail-closed 读取，但未证明后续自动/显式收敛策略）；
  后台 rebuild 窗口持续写入；degraded write；torn write；物理热插拔；跨机；
  掉电；正式性能。
- 不改变卷格式、阵列记录格式、确认边界或重试语义。


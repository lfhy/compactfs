# RAID/EC 并发降级读（真实 Local，2026-12-08）

## 结论

在真实 `backend.Local` 成员上，已提交对象在容错范围内丢失成员时：

- 16 个并发 reader × 25 次完整读取全部成功，payload 逐字节一致；
- `Stat` 继续 fail closed：它是“全副本完整”的视图，不会在缺成员时宣称完整冗余；
- 再失一个成员超过容错后，`Get` 返回 `ErrArrayUnavailable`；
- 恢复一个成员后读取恢复；恢复全部成员后 `Stat` 恢复；
- 没有触发 rebuild、没有降级写，也没有放宽确认边界。

## 覆盖

`TestArrayConcurrentDegradedReadsOnRealLocal`
（`fs/backend/array_degraded_read_local_test.go`）：

| 布局 | 成员数 | 容错 | 注入 |
|---|---:|---:|---|
| raid5 | 4 | 1 | 选中条带尾部 1 个成员所有 `Get`/`Stat` 返回 `EIO` |
| ec(k=4,m=2) | 6 | 2 | 选中条带尾部 2 个成员返回 `EIO` |

每个子测试：

1. 写入并 `Stat` 成功，确认对象完整；
2. 注入成员读 EIO；
3. 16 goroutine × 25 次 `Get` 全量读回并比对；
4. 断言 `Stat` 仍为 `ErrArrayUnavailable`；
5. 再下线一个成员，断言 `Get` 为 `ErrArrayUnavailable`；
6. 恢复该成员，`Get` 成功但仍为降级；恢复全部成员后 `Stat` 成功。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run TestArrayConcurrentDegradedReadsOnRealLocal -count=3
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run TestArrayConcurrentDegradedReadsOnRealLocal -count=1
```

结果：normal `-count=3` PASS 1.236s，focused race PASS 2.015s。

## 边界

- EIO 是进程内确定性注入，不是物理设备错误、短写或 torn write；
- 只覆盖同进程、已提交对象、容错范围内的并发读；没有后台 rebuild 同时进行；
- degraded write 仍默认拒绝；
- 不是跨机、掉电或正式性能；`Stat` 的 fail-closed 语义保持不变。


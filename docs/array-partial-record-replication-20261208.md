# RAID/EC partial commit-record replication convergence（2026-12-08）

## 结论

在 7 种真实 `backend.Local` 成员布局上，所有分片已落盘、只有一条成员 commit record
发布失败时：

- `PutImmutable` 返回 `ErrArrayUnavailable` 包裹注入的 `EIO`，不会确认成功；
- 失败成员的 record 为 `ErrNotFound`，至少一个兄弟成员已有同一 record；
- fault 未清除前，`Stat` 继续 fail closed（`ErrArrayUnavailable`），
  不会把“缺一份 record 副本”的对象当成完整持久化；
- 清除 fault 后，下一次 `Stat` 会把同一条 record 复制到缺失成员，逐成员字节一致；
- 同一对象可正常读回，重开数组仍可读；
- 对同一 payload 的重复 `PutImmutable` 返回 `ErrExists`，而不是静默重写。

最后一条是本次实测出的接口边界：partial record 已经使对象“存在”，
所以调用方遇到不明确的写失败时，必须用 `Stat`/读回校对内容，
不能把失败当作“对象不存在”后再盲目重放。

## 测试

`TestArrayPartialRecordReplicationConvergesOnRealLocal`
（`fs/backend/array_partial_record_local_test.go`）：

- 布局：raid1、raid5、raid6、raid10、raid50、raid60、ec(k=4,m=2)；
- 成员：每个布局独立目录下的真实 `backend.Local` 树；
- 注入：只对选中条带最后一个成员的 `/objects/` `PutImmutable` 返回 `EIO`；
  `/parts/` 写入全部成功；
- 断言：见上；每个布局都检查 record 字节一致、payload 读回、
  重开后 `Stat`/读回、临时文件不泄漏。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run TestArrayPartialRecordReplicationConvergesOnRealLocal -count=3
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run TestArrayPartialRecordReplicationConvergesOnRealLocal -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
```

结果：normal `-count=3` PASS 0.390s，focused race PASS 1.238s，
backend 整包 PASS 8.766s。

## 边界

- fault 是进程内真实 `backend.Local` 上的确定性注入，不是物理设备 EIO、
  短写、torn write 或热插拔；
- 只验证同进程、同一数组实例与重开；不是跨机、掉电或正式性能；
- 没有修改产品代码、record 格式、`CPFSAO01`/superblock/part/volume 格式、
  Sync 或确认边界；
- “partial record 后重复 immutable 写返回 `ErrExists`” 保持现有不可变语义，
  需由调用方以读回校对处理不确定结果。


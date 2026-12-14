# Raw-first quiet-window profile (2026-12-14)

## 目的和边界

这一步只定位 raw-first 前台写入变慢的原因，并修复一个确认路径上的本地调度竞争。
测试使用 `/srv/compactfs-xfs/disk2` 下的隔离根，64 KiB 固定 chunk、三个
`backend.Local` Data 副本、八个并发 writer、CGO 关闭和 `GOWORK=off`。这是同宿主
HTTP/RF3 诊断，不是跨物理机、掉电、100k/1M 资格或正式性能结论；所有受控矩阵仍低于
每个独立矩阵一百万个文件对象/操作记录的上限。

## 变更前 profile

原始采样根为
`/srv/compactfs-xfs/disk2/cpfs-profile-sync-20261214.kaSvjw`（同步 gzip，200 次）和
`/srv/compactfs-xfs/disk2/cpfs-profile-rawfirst-20261214.152809`（raw-first，200 次）。
同步路径为 `37,231,959 ns/op`、`14.08 MB/s`、`4,653,995 confirm-ns/op`；raw-first
为 `54,756,668 ns/op`、`9.57 MB/s`、`6,844,583 confirm-ns/op`，并另有
`2,249,881 drain-ns/op`。

raw-first CPU 样本（12.27 s）主要落在：

- `internal/runtime/syscall/linux.Syscall6` 7.15 s（58.27%）；
- `backend.Local.PutImmutable` 2.30 s（18.74%），其中 `fsync` 2.05 s（16.71%）；
- `data.Server.put` 累计 5.34 s（43.52%）；
- `AsyncCompactor.compact` 约 1.00 s（8.15%）。

分配 profile 中 `meta.Namespace.Snapshot`/`meta.cloneEntry` 及 compactor worker 占据
约 482 MB（22%）的累计分配。mutex profile 只有 9.74 ms，故没有证据支持用进程内
全局锁或 mutex 解决；真正的前台竞争是后台 worker 在写入突发期间重复 RF3
representation upload、目录/对象持久化和 namespace replacement。

## 实现

`AsyncCompactor` 新增有界 `QuietPeriod` 调度（零值为 100 ms）。每个 raw hint 只更新
本地 `lastEnqueue`；worker 在最近一次 hint 后持续静默一个窗口才开始 compact。队列仍
有界，周期扫描仍会找回丢失 hint；compact 仍重新读取 namespace/placement，使用原有
placement expected-record CAS 和 namespace expected-ref CAS。这个窗口不参与一致性、租约、
fencing 或确认判断，也不改变 raw mapping 已经完成 RF3+namespace durable commit 的边界。

基准夹具的恢复扫描从 20 ms 调为 250 ms，避免测试本身用紧扫描制造 Snapshot 分配竞争；
生产默认扫描仍为 5 s。该调整只影响测试调度，不改变卷格式或网络协议。

## 变更后 sanity run

同一 fixture 的一次 40 次 sanity 运行（根目录
`/srv/compactfs-xfs/disk2/cpfs-quiet-bench-20261214.153823`）得到：

| lane | ns/op | MB/s | confirm-ns/op | drain-ns/op |
| --- | ---: | ---: | ---: | ---: |
| sync-gzip | 34,712,288 | 15.10 | 4,339,035 | — |
| raw-first-gzip | 35,576,432 | 14.74 | 4,447,053 | 5,244,576 |

这不是正式 old/new A/B（运行次数、工作树和测试夹具调度不同），不能把表中数字外推为
跨机吞吐；它只证明后台静默窗口消除了原先明显的 raw-first 失速。变更后 100 次
raw-first profile（`cpfs-quiet-profile-20261214.153905`）仍显示 `Data.put`、
`Local.PutImmutable/ImportFile` 和 `fsync` 是主成本，mutex 仍约 10 ms。下一步如果
继续追求更高吞吐，应审计 RF3/placement/Authority 的可合并持久边界；不能通过关闭
`Sync`、异步确认或跳过完整性检查换取数字。

## 验证

已运行：

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'TestAsyncCompactor(WaitsForQuietPeriod|RawFirstAndRetries|StartupScanFindsRawReference|LeavesConcurrentNamespaceWriterUntouched)$' -count=3
```

结果为 PASS。完整仓库 test/vet/build 和 race 验证在提交前执行；未产生用户数据改动。

随后在同一命令形状下做了一次 200 次匹配 sanity run，根目录为
`/srv/compactfs-xfs/disk2/cpfs-quiet-matched-20261214.155009`：sync-gzip
`36,161,839 ns/op`、`14.50 MB/s`、`4,520,230 confirm-ns/op`；raw-first-gzip
`40,965,869 ns/op`、`12.80 MB/s`、`6,540,082 drain-ns/op`、
`5,120,733 B/op`。这次仍只作为调度回归信号，不能取代历史三轮 A/B 或正式资格；它说明
静默窗口改善了前台确认，但后台 representation upload 的总 drain 成本仍然存在。

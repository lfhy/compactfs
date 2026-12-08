# 写路径：跨文件系统 ImportFile 不再冗余同步 staging（2026-12-08）

范围：`fs/backend.Local.ImportFile`。无 wire、卷格式、确认边界、RF3 或 quorum 变化。

## 归因证据

在 disk4 隔离目录对 `BenchmarkDirectFixedRawWriteMissDisk`（4 KiB，真实 `backend.Local`，
3 副本，41 次写入）做 `strace -f -y -T -e trace=fsync,fdatasync` 统计：

- 每次写入约 20.5 次 `fsync`/`fdatasync`；总调用 878 次（41 writings）。
- 其中 `compactfs-data-*`（Data 服务 staging 临时文件）126 次，即每次写入 3 次
  （每副本一次），单次平均 0.38 ms，是单次最贵的 fsync 类别。
- 同一次写入该 staging 文件随后被重新读取并复制进 disk4 对象目录，复制目标再进行
  一次“必做”的 fsync；也就是说跨文件系统的 staging 数据被同步了两次。
- 该 staging 目录来自 `t.TempDir()`（/tmp，另一设备），而对象库在 disk4；硬链接
  必然 `EXDEV`，`ImportFile` 的 `source.Sync()` 后仍会走流式回退，同时还会额外做
  一次注定失败的同目录 `os.Link` 尝试。

## 变更

`ImportFile` 在同步 staging 前先用 `fstat` 的 `Stat_t.Dev` 比较源 inode 与目标对象
目录所在设备：

- 设备不同 → 直接返回 `ErrNotSupported`，由上层已有的流式 `PutImmutable` 回退
  读取同一 fd 并在目标目录内完成唯一一次持久化。源文件不再被同步、不再做注定
  失败的 link 尝试。
- 设备相同或无法取得元数据 → 保持原顺序：`source.Sync()` → 条件硬链接 →
  目录 `SyncDir`。零复制语义和“数据先持久、名字后发布”的顺序不变。
- 非 Linux 保持原路径（`import_link_other.go`），因为其 pathname link 回退仍可能成功。

## 结果（同窗口 matched A/B）

同一主机、同一 disk4 XFS/NVMe、同一 load 窗口，旧/新测试二进制交替各跑 6 轮
（100 iterations，4 KiB）：

| 版本 | 样本（ns/op） | 中位数 |
| --- | --- | --- |
| 旧（HEAD 2725e763） | 4,249,919 / 4,125,394 / 4,217,049 / 4,148,873 / 4,353,961 / 4,240,416 | 4,228,732 |
| 新 | 3,645,160 / 4,131,984 / 3,753,277 / 3,732,206 / 3,657,660 / 3,670,180 | 3,704,439 |

中位数约 -12.4%，均值约 -10.4%。strace 计数从 878 降到 751（少 127 次 fsync），
即每次写入少 3 次 staging fsync，与每副本一次吻合。

## 边界

- 仅同宿主本机磁盘证据；不是跨物理机、掉电或正式性能资格。
- 该优化只删除“复制路径上的冗余持久化”，没有关闭任何 Sync，也没有改变
  Local 对象发布顺序、RF3 副本数、Lease/Fencing 或 quorum 语义。
- 若部署把 Data staging 与对象库放在同一文件系统，本来就走硬链接零复制路径，
  本次变更不改变其结果（仅在同一设备上保留了原来的 source.Sync）。
- 未采用 group commit / `syncfs`（此前已测：+25.3%，见
  [local syncfs screen](writepath-local-syncfs-screen-20261208.md)）。

## 验证

- `CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1`
- 新增 `TestLocalImportCrossDeviceSkipsStagingSync`（真实跨设备目录，拒绝后可流式回退读回）
  与 `TestLocalImportSameDeviceKeepsLinkPath`（同设备仍为硬链接零复制）
- `./fs/cluster/data`、`./fs/cluster/files`、全量 `go test ./... -p 1`、`go vet ./...`、
  纯 Go `go build -trimpath -o bin/compactfs .`


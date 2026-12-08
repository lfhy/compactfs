# 当前 HEAD old/current 2×(1,000/10,000) producer 结果（2026-12-08）

基线：`fba95e25`（direct/session 门禁台账之后），tree
`9c3b82a9…`，工作树干净。本轮按“每个独立基准矩阵最多 1,000,000 个文件对象/
操作记录”的口径声明并实跑 2 轮 × 1,000、10,000；producer 自报
`file_record_floor.minimum_total = 687,398`，低于上限但仍标 `not_proven`，因为它
不含副本、native KV、Data 文件和工件。

3 轮 × 1k/10k 的声明会达到 1,031,097，超过 1,000,000，脚本在启动任何 workload
前按设计拒绝；没有为了凑轮数改口径。因此本轮是 2×2，不是 3×2。

## 运行与证据

- legacy：`f761ef6e` detached checkout
  `/srv/compactfs-xfs/disk4/oldcmp-legacy-f761ef6e`。
- current：`/root/compactfs`，`--allow-nondetached`，clean branch `main`。
- 运行根：`/srv/compactfs-xfs/disk4/oldcmp-fba95e25-2x2-dUJlLXZk`。
- producer report：`report-exec.json`，SHA-256
  `bb742ab3f8886dcb81b7b9b2baf3d41c6d5b766e4e116afcd37289fdd6888d00`，
  `status=pass`，`success=true`，wall 1,896.377s，零 stage 失败。
- current product ELF `6a400de5…`，client ELF `fa2c107b…`。
- 运行只写 disk4 隔离根，没有触碰 `/data1`。

## 吞吐（同宿主、单 writer、三 Meta + 三 RF3 Data）

| scale | 操作 | current ops/s | legacy ops/s | current/legacy |
| ---: | --- | ---: | ---: | ---: |
| 10,000 | write | 120.023 | 1,214.467 | 0.0988 |
| 10,000 | append | 70.151 | 1,112.452 | 0.0631 |
| 10,000 | random_write | 102.294 | 1,131.544 | 0.0904 |
| 10,000 | random_read | 297.567 | 34,994.373 | 0.0085 |
| 10,000 | stat | 1,252.288 | 798,136.439 | 0.00157 |
| 10,000 | list | 73,100.254 | 3,079,271.570 | 0.0237 |

与 2026-12-07 `d06f8e03` 的 2×2 相比，10,000 write 由 117.340 到 120.023
（+2.3%），stat 由 1,225.892 到 1,252.288（+2.2%），list 由 81,314.235 到
73,100.254（−10.1%，窗口与缓存差异，不作回归归因）。这组数字只描述两个
source 在同一宿主窗口的 producer 结果。

## Verifier：未通过，保留 FAIL

独立 verifier 在检查 provenance 时拒绝：`current source must be detached`。
producer 使用 `--allow-nondetached` 记录了 `detached=false`，所以 verifier 在
任何工件重散列前就 fail；输出
`verification-exec.json`（SHA-256
`9ba7f99c98caefbc3336e03cfecb8121caedd3bda1dd8570a737e173324d7c6f`）为
`status=fail`。没有修改 report、没有伪造 detached 字段、没有把它当成 PASS。
本轮因此只算 producer 证据，不算正式 old/current 资格。

## 解释边界

- 三 Data 进程在本机共享同一 `nvme0n1`：RF3 的三个 fsync 在同一设备上排队，
  这是 10× 差距的主要结构性来源之一；跨三台物理机可能并行，但不能用本机结果
  推断。
- `syncfs` group commit 的候选在同一窗口实测 32 并发反而慢 25%，已撤回；
  见[筛选记录](writepath-local-syncfs-screen-20261208.md)。
- 本轮不覆盖跨机、物理掉电、RAID/EC、网络分区、lease takeover 或正式性能目标。
- 原始报告、raw stage 和失败 verifier 输出保留在 disk4 运行根；仓库只提交本记录。

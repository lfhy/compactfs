# RAID/EC Multi-Writer 当前 HEAD 八布局验收（`ec2981a3`）

## 结论

在 clean detached source `ec2981a341af60044b23a9d415a6e8b5d62da675`（tree
`12e7982a9f28ae1f566bf983c2eff213d38cff06`）上，真实本地多进程矩阵对
RAID0、RAID1、RAID5、RAID6、RAID10、RAID50、RAID60 和 EC 全部通过：

- runner `status=pass`；
- `matrix_validation.ok=true`，8/8 level，`errors=[]`；
- 所有 level 的最终 full SHA-256 verify 为 `ok=true`；
- 86 个逻辑对象、117,747,172 bytes 全部读回校验；
- EC FUSE 与 direct writer 重叠写入 4 个对象、14,680,086 bytes，卸载后
  remount 和成员树校验一致；
- `cleanup_terminal`：0 owned process、0 mount、0 active cap1m process；
- source/main HEAD、tree 和状态在运行前后稳定，artifact/source digest 稳定。

本矩阵绑定 `ec2981a3`，取代已不再绑定当前 HEAD 的 `9c9b16d` 八布局资格。
它是功能与故障恢复矩阵验收，不是吞吐基准；不能用本结果推导 IOPS、带宽或
跨物理主机性能。

## 身份与产物

| 项目 | 值 |
|---|---|
| run root | `/srv/compactfs-xfs/disk4/raid-ec-ec2981a3-RAHhMedQ` |
| product commit/tree | `ec2981a341af60044b23a9d415a6e8b5d62da675` / `12e7982a9f28ae1f566bf983c2eff213d38cff06` |
| product binary SHA-256 | `322684aa7c05399531231418ccdeb471e9e070207bc46a5322fb97b7c3e70b6b` |
| helper SHA-256 | `cecf59fa8271ab10a49d794c0c9f0b66c80b9f515ffbebb9cd0010dfb0b88fa8` |
| helper source SHA-256 | `aa1b68d11e37385d8d094c309867869db01cd31bf67666d3840fb3a64e901375` |
| runner SHA-256 | `2dd9ba9c72a159a152a4fd2504b4f39e60c53ad0610959d020f844093fc018ea` |
| report SHA-256 | `7c3df4427e44bd19f08bc22c813e14018fb83c18ce141c2384c014f16ed8ff44` |
| events SHA-256 | `6b6a0f6b40eebeb7f60284e13722e8373b8886fa29e55a33ce8371f23211bfee` |
| start / finish UTC | `2026-12-08T17:00:09.221344Z` / `2026-12-08T17:00:31.168569Z` |
| source status | clean before/after；HEAD/tree 未变；产物 digest 稳定 |
| host | Linux `6.12.0-211.73.1.el10_2.x86_64`，96 logical CPU，XFS `/dev/nvme0n1` |

上游 cap1m completion 证据只作为资源互斥门禁输入：
`/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-bd163ca-KjgFWOzzWA/cap1m/report.json`，
SHA-256 `7f954837686cd780ffbe2f7891e0efbfc68984e3f7a3b668d16aa7f9d4d50f08`，
其 `success=true`。

`matrix-run` 是早期 preflight 失败目录；本验收只引用 `matrix-run2`。

## 执行命令

```bash
python3 -B scripts/verify-arrays-multiwriter.py \
  --root "$runroot/matrix-run2" \
  --binary "$runroot/bin/compactfs" \
  --helper "$runroot/harness/array_evidence" \
  --source "$runroot/src" \
  --helper-source "$runroot/src/scripts/array-multiwriter-evidence.go" \
  --levels raid0,raid1,raid5,raid6,raid10,raid50,raid60,ec
```

clean clone 先检出 `ec2981a3`，再以 `CGO_ENABLED=0 GOWORK=off` 和
`-trimpath` 构建 product/helper。该 run 使用全新隔离根，未复用或删除历史
evidence。

## 八布局结果

| Layout | Geometry | Writers / groups | Final objects | Final bytes |
|---|---|---:|---:|---:|
| RAID0 | 2 members, width 1 | 4 / 2 | 7 | 11,404,353 |
| RAID1 | 2 mirrors | 4 / 1 | 10 | 14,288,592 |
| RAID5 | 2 data + 1 parity, 256 KiB rows | 4 / 1 | 13 | 15,876,587 |
| RAID6 | 2 data + 2 parity | 4 / 1 | 10 | 14,288,592 |
| RAID10 | 2 mirror pairs | 4 / 2 | 11 | 15,337,487 |
| RAID50 | 2×(2 data + 1 parity) | 4 / 2 | 11 | 15,337,487 |
| RAID60 | 2×(2 data + 2 parity) | 4 / 2 | 11 | 15,337,487 |
| EC | 4 data + 2 parity | 4 / 1 | 13 | 15,876,587 |

共同验证：

- 不同对象独立 writer 全部提交；同 key/同 geometry 的 `Put`、
  `PutImmutable` 和 `Delete` 竞争只允许一个 winner，其余 `busy`；
- 256 KiB row stripe 包含 partial final stripe；产品没有 in-place shared
  parity-stripe update primitive；
- 单成员丢失时写 fail closed；RAID10/50/60 未受影响 group 仍可写；
- repair 期间新对象写成功、同 key Delete busy，repair 后第二次成员丢失可从
  重建分片读回；
- RAID5/50 丢一个数据分片、RAID6/60/EC 丢两个数据分片仍完整校验；
- RAID5/EC chunk gzip winner、zstd duplicate 收敛，物理树不重复，degraded
  read 与 repair 后解码正常；
- RAID5/EC stale owner-marker 子进程 `SIGKILL` 后写入 fail closed，精确
  fingerprint 清理后恢复；
- commit-record 失败窗口：成员缺失时 degraded read 暴露主记录的新 payload；
  恢复成员后分叉 live records 使 `Get`/`Repair` fail closed；显式 authorize
  后重新统一，readback SHA 正确；
- tombstone 失败窗口保留主 tombstone；成功删除后主成员丢失不会复活旧正文；
- EC FUSE 文件与 direct helper 并发写，完整成员树和 remount SHA 一致。

Go 定向测试在此前的 `e8cfcf52` 已通过：focused backend 0.319s、`fs/backend`
12.522s、`cmd/array` 2.293s、focused race 1.331s。`ec2981a3` 只新增文档，
产品树与 `e8cfcf52` 相同。

## 已知边界

- “写失败后成员仍缺失时 degraded read 可见未确认 payload”被矩阵显式记录；
  这是当前无 generation/epoch record 的行为。若目标是未确认写绝不可见，需要
  产品级 fencing/generation 改造，不能靠测试顺序解决。
- 压缩/去重矩阵只覆盖 RAID5 与 EC；没有 RAID0/1/6/10/50/60 chunk 压缩与
  repair 全矩阵，也没有 dedup 引用计数删除/GC 全路径。
- repair 覆盖单成员丢失；RAID6/60/EC 同时双成员 rebuild、RAID10 多 pair、
  RAID50 多 group 同时故障未覆盖。
- members 是同宿主 Local 目录；不证明独立物理盘/控制器缓存/掉电/torn write、
  跨主机、S3 conditional 语义或旧 binary 混写。
- 本 run 关闭 metadata backup 交互；metadata backup 与成员丢失组合未覆盖。
- FUSE 与 direct writer 只覆盖 EC 4 objects；其他布局和更复杂 namespace
  组合未覆盖。
- 物理热插拔/EIO/torn write、重建期间长稳态吞吐和正式性能仍 OPEN。

因此可把“当前 HEAD 八布局 multi-writer 功能矩阵”标为 PASS，但不能把其余
上述边界标为完成。


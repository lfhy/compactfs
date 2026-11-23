# RAID/EC Multi-Writer 当前 HEAD 八布局验收（`9c9b16d`）

## 结论

在 clean detached source `9c9b16dbc929aa08804c4e6e0167f63fbe092702`（tree
`ed40b63aaa96a07c7a92e4bd396e69e18640f568`）上，修正后的真实本地多进程矩阵
对 RAID0、RAID1、RAID5、RAID6、RAID10、RAID50、RAID60 和 EC 全部通过：

- runner `status=pass`；
- `matrix_validation.ok=true`，8/8 level，`errors=[]`；
- 所有 level 的最终 full SHA-256 verify 为 `ok=true`；
- 86 个逻辑对象、117,747,172 bytes 全部读回校验；
- EC FUSE 与 direct writer 重叠写入 4 个对象、14,680,086 bytes，卸载后
  remount 和成员树校验一致；
- `cleanup_terminal`：0 owned process、0 mount、0 active cap1m process；
- source/main HEAD 与状态在运行前后稳定，artifact/source digest 稳定。

这是功能与故障恢复矩阵验收，不是吞吐基准；不能用本结果推导 IOPS、带宽或
跨物理主机性能。

## 身份与产物

| 项目 | 值 |
|---|---|
| run root | `/srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-9c9b16d.WY7x6bmY` |
| product commit/tree | `9c9b16dbc929aa08804c4e6e0167f63fbe092702` / `ed40b63aaa96a07c7a92e4bd396e69e18640f568` |
| product binary SHA-256 | `fb04f2bebbc8d23002293560b6b790cba8d937e860d9d36de7d394c6455f745b` |
| helper SHA-256 | `dc41dfa33cb23196114fb638006c271ec4491a459a91397e2f0bc062538aeb13` |
| helper source SHA-256 | `aa1b68d11e37385d8d094c309867869db01cd31bf67666d3840fb3a64e901375` |
| runner SHA-256 | `2dd9ba9c72a159a152a4fd2504b4f39e60c53ad0610959d020f844093fc018ea` |
| report SHA-256 | `ecfb49a31303afa00827d475f18f0ae32628e11f597b5b1d05fb4e753d07ca08` |
| events SHA-256 | `647fe93f355fd2d1d444c2440f61510ed0452f0222167606afc9e08e905c1621` |
| start / finish UTC | `2026-11-23T18:20:27.488466Z` / `2026-11-23T18:20:45.134641Z` |
| source status | clean before/after；主树 dirty 状态在运行前后一致 |
| host | Linux `6.12.0-211.73.1.el10_2.x86_64`，96 logical CPU，XFS `/dev/nvme0n1` |

上游 cap1m completion 证据只作为资源互斥门禁输入：
`/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-bd163ca-KjgFWOzzWA/cap1m/report.json`，
SHA-256 `7f954837686cd780ffbe2f7891e0efbfc68984e3f7a3b668d16aa7f9d4d50f08`，
其 `success=true`。

## 执行命令

```bash
python3 -B scripts/verify-arrays-multiwriter.py \
  --root "$runroot/matrix-run" \
  --binary "$runroot/bin/compactfs" \
  --helper "$runroot/harness/array_evidence" \
  --source "$runroot/src" \
  --helper-source "$runroot/src/scripts/array-multiwriter-evidence.go" \
  --levels raid0,raid1,raid5,raid6,raid10,raid50,raid60,ec
```

clean clone 先检出 `9c9b16d`，再以 `CGO_ENABLED=0 GOWORK=off` 和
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

Go 定向测试在同一 clean source 通过：

```text
CGO_ENABLED=0 GOWORK=off go test -count=1 ./fs/backend ./fs/chunk
ok github.com/lfhy/compactfs/fs/backend  4.734s
ok github.com/lfhy/compactfs/fs/chunk    0.332s

PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-arrays-multiwriter_test.py
Ran 7 tests
OK
```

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

因此可把“当前 HEAD 八布局 multi-writer 功能矩阵”标为 PASS，但不能把其余
上述边界标为完成。

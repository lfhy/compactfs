# RAID/EC 多 Writer 真实进程并发验证（`766eae3`）

日期：2026-11-23。本报告绑定隔离 worktree 中已提交的测试工具源码
`38ea61ff21d271446932032e35213cb782f01042`，不是把 `d23299d` 的单 Writer 九布局结果改写为并发结论。

## 身份与原始证据

- 产品基线：`766eae32769e0a531c73528afefaaf9495466e7d`。测试工具独立提交
  `38ea61ff21d271446932032e35213cb782f01042`，提交树
  `be96c0591881aa6f03ba4143ea0f593bde86d51e`；该提交只新增/修改
  `scripts/`、`docs/` 和 `codemap/directories.md`，`766eae3..38ea61f` 的
  `fs/backend`、`fs/chunk` 产品文件差异为空。
- 隔离源码：`/srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3.StIGkkas/src`。
  runner 开始和结束时均为 clean，source HEAD/tree 不变，八个
  `fs/backend`/`fs/chunk` 相关文件的前后 SHA 相同。
- 产品 ELF：`/srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3.StIGkkas/bin/compactfs-final`，
  SHA-256 `2b91fa933c7db75679f6e192aefc17e628d86ba33a6de242df27845143370d24`。
- helper ELF：`/srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3.StIGkkas/harness/array_evidence-final`，
  SHA-256 `a274e52053a9566f4837484561cd954ca7bffca51c63f71cfcb0a6482ee24457`。
- helper 源码 `scripts/array-multiwriter-evidence.go` SHA-256
  `343741a9854c260a1047b5822ca89017ba82e74c427e5aff341c57f8f91db07f`；
  runner `scripts/verify-arrays-multiwriter.py` SHA-256
  `d21d65f4ef7d230b9241f6be27b42cc8d3aaed6cda3c39ced0b3d23172dd1911`。
- 原始证据根：`/srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3-final`。
  `matrix/report.json` SHA-256
  `b697ded18ed941d0792914607aaf1eb417e9f70b6f8c7152927490373707d59c`，
  `events.jsonl` SHA-256
  `519afefa461cf1fc2d0d7775b609ebb81b7c1586edc4e2fcfaa982f048500dec`。
  3332 个文件、685 MiB，数据保留为证据，未归档进 Git。
- 运行窗口 `2026-11-22T23:10:02.905962Z` 至
  `2026-11-22T23:10:21.975709Z`（约 19.1 s）。四项 artifact 在运行前后 SHA
  完全一致；source clean/stable、main clean/unchanged、`git diff --check` 均通过。
  runner 观察到主树 HEAD 为 `ed59ea5`；`766eae3..ed59ea5` 的
  `fs/backend`、`fs/chunk` 差异仍为空。证据只绑定上面的 source/tree/ELF，
  不把其他 HEAD 的结果回填。

所有数据、成员目录、spool、日志和 FUSE mount 都在 disk4 本轮随机根内。直接 Array
路径是 Local API，不监听 TCP；`fuse.tcp_ports=[]` 是实际终态，不是丢字段。本轮没有
新建服务端口，也没有触碰 cap1m 的进程、端口或目录。

## 构建与前置门禁

从上述 clean worktree 执行：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend ./fs/chunk -count=1
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-arrays-multiwriter_test.py
CGO_ENABLED=0 GOWORK=off go build -trimpath \
  -o ../bin/compactfs-final .
CGO_ENABLED=0 GOWORK=off go build -trimpath \
  -o ../harness/array_evidence-final scripts/array-multiwriter-evidence.go
python3 -B scripts/verify-arrays.py \
  --binary ../bin/compactfs-final --directory ../raid5-smoke-final --levels raid5
```

结果：

- `fs/backend` 2.259 s、`fs/chunk` 0.363 s，均 `ok`。
- runner Python 单测 `Ran 5 tests ... OK`。
- RAID5 隔离 smoke PASS：真实 FUSE 写入后完成 `sync`、SHA 校验；丢失成员后
  降级读回，Repair 6 个对象；`encoded_bytes=4,221,800`，总耗时 1.098 s。
- 正式矩阵命令：

```bash
python3 -B scripts/verify-arrays-multiwriter.py \
  --root /srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3-final \
  --binary /srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3.StIGkkas/bin/compactfs-final \
  --helper /srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3.StIGkkas/harness/array_evidence-final \
  --source /srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3.StIGkkas/src \
  --levels raid0,raid1,raid5,raid6,raid10,raid50,raid60,ec
```

## 八布局结果

每个布局的 4 个真实 helper 子进程都先写 ready、全部存活后统一放行，再写不同逻辑
对象。最终逻辑 key 集合和跟踪集合完全相等，无重复，对象数与 `verified` 一致。

| 布局 | 成员/组几何 | final objects | final logical bytes | 4 进程并发 | 共享几何并发组 |
|---|---|---:|---:|---|---|
| RAID0 | 2 成员；每 key 选 1 | 7 | 11,404,353 | 4/4 | 2 组，各 2 Writer |
| RAID1 | 2 镜像 | 10 | 14,288,592 | 4/4 | 1 组，4 Writer |
| RAID5 | 3 = 2 data + 1 parity | 13 | 15,876,587 | 4/4 | 1 组，4 Writer |
| RAID6 | 4 = 2 data + 2 parity | 10 | 14,288,592 | 4/4 | 1 组，4 Writer |
| RAID10 | 4 = 2×2 mirror pair | 11 | 15,337,487 | 4/4 | 2 组，各 2 Writer |
| RAID50 | 6 = 2×(2 data + 1 parity) | 11 | 15,337,487 | 4/4 | 2 组，各 2 Writer |
| RAID60 | 8 = 2×(2 data + 2 parity) | 11 | 15,337,487 | 4/4 | 2 组，各 2 Writer |
| EC | 6 = 4 data + 2 parity | 13 | 15,876,587 | 4/4 | 1 组，4 Writer |

合计最终 86 个逻辑对象、117,747,172 逻辑字节。并发 distinct 数据集统一为
2,097,409 bytes；RAID5/6/50/60 的成员 part 为 1,310,720 bytes、EC 为
786,432 bytes，均为 256 KiB row stripe 的 partial-final-stripe；
RAID0/1/10 不做 row parity，part 是整个 representation。每个布局的全部最终对象
逐对象完整 SHA-256 读回；member namespace 没有遗留 owner marker 或
`.compactfs-*` 临时文件。

## 同对象、同几何竞争

对每个布局，先持真实 per-object owner marker，再用独立进程对同一逻辑 key 发起
Put、PutImmutable 和 Delete。三次竞争者全部返回 `busy`；仅 gated winner 成功。
RAID5/6/50/60/EC 的 winner 与 competitor 使用相同长度和相同 partial-final-stripe
几何，最终只有一个提交记录内容，记录在所有所选成员字节相同；busy competitor 的
representation digest 没有出现在任何成员的 part 路径。RAID1/10 的镜像记录也
逐字节一致。

| 布局 | same-object part bytes | row stripe | partial final stripe | 结果 |
|---|---:|---:|---|---|
| RAID0 | 1,310,731 | 0 | 不适用 | winner；Put/Immutable/Delete 竞争均 busy |
| RAID1 | 1,310,731 | 0 | 不适用 | 两镜像唯一记录；三者均 busy |
| RAID5 | 786,432 | 262,144 | true | 三成员唯一记录；三者均 busy |
| RAID6 | 786,432 | 262,144 | true | 四成员唯一记录；三者均 busy |
| RAID10 | 1,310,731 | 0 | 不适用 | 镜像对唯一记录；三者均 busy |
| RAID50 | 786,432 | 262,144 | true | 三成员唯一记录；三者均 busy |
| RAID60 | 786,432 | 262,144 | true | 四成员唯一记录；三者均 busy |
| EC | 524,288 | 262,144 | true | 六成员唯一记录；三者均 busy |

产品没有“共享 partial stripe 原位更新”原语：一个逻辑 key 的更新总是完整 immutable
representation、新 part key 和新提交记录。因此矩阵中的
`partial_stripe_in_place_shared_update=false` 是源码派生能力结论；真实运行证明的是
同 stripe 几何、同 key 的竞争在 per-object marker 处 fail closed。不能据此声称支持
多 Writer 原地改写同一 parity 扇区。

## 丢成员、重建中写与恢复

对每个冗余布局移除一个实际 member 目录，再做受影响 key 的写：

- 丢失主成员和丢失非主成员的新写均为 `unavailable`，不出现“半成功”。
- RAID0 单成员丢失后读回失败，不声明降级。
- RAID1、RAID5/6、RAID10/50/60、EC 均可按容错边界完整 SHA 降级读回。
- RAID10/50/60 还选择一个不包含失成员的独立组写入，并立即按 SHA 读回成功。

随后用空替换成员启动 gated Repair。Repair 尚未结束时：

- 写一个触及重建成员的新对象成功；
- 对正在 Repair 的同 key Delete 返回 `busy`；
- 放行 Repair 后，所有原本触及失成员的对象再次 Repair，完整 verify 通过；
- 再移除一个幸存成员，此时重建成员参与恢复，原对象仍完整 SHA 读回；
- 恢复成员并重写原 key，读回新 SHA；RAID50/60 非受影响组内容也已单独校验。

`redundancy_readback` 对每个冗余布局的每个最终对象，按容错能力移除 data shard：

- RAID1/RAID10 每个对象失 1 个镜像副本；
- RAID5/RAID50 每个对象失 1 data shard；
- RAID6/RAID60 每个对象失 2 data shard；
- EC 每个对象失 2 data shard（4+2）。

所有对象均完整 SHA 读回。原始 parity 字节不是产品公开对象，因此没有把内部
parity 文件单独当作黑盒 checksum；证据是真实解码读回、Repair 后统一记录/part，以及
“再丢一个幸存成员、由重建成员参与恢复”的第二层负控。

## 提交、Delete 与 Repair 边界

> 本节记录 `766eae3` 当时的产品语义。`21a1616` 后，若失败写留下的旧成员记录恢复可达，
> 观测到两份不同的完整 live record 会使 Get/Stat/Repair/覆盖写 fail closed；不再由 Repair
> 在无 generation 的格式上猜测“当前 representation”。适配后的多进程 runner 必须先验证
> `unavailable` + record divergence，再经过显式停写的权威副本选择 helper 恢复。当前 HEAD
> 的新矩阵尚未执行，历史 PASS 不得直接沿用为 fail-closed 行为证据。

真实进程在记录或 tombstone 已发布到主成员、但复制到其余成员失败时，返回错误而不是
跨成员假成功。实际状态是：

- 新写：返回 `unavailable`；主成员可能已发布本次 record，而恢复的旧成员仍有旧 record。
  两份完整有效 live record 现在使后续读取、Stat、Repair 和覆盖写全部 fail closed；必须
  停写、人工确认权威版本并通过独立恢复流程统一 record，不能靠成员顺序或自动 Repair 裁决。
- Delete：返回 `unavailable`；主成员 tombstone 可使该侧读为 `not_found`，但主成员
  不可用时另一成员仍可能暴露旧 payload。这是删除确认失败的实际可见性边界，不能把
  错误返回当作“所有副本都未变”。清理 tombstone 后重新写回，最终 SHA 正确。
- 成功 Delete 后移除主成员：Get 仍为 `not_found`；恢复主成员后 Get 仍为
  `not_found`；Repair 返回 `not_found`，不能借 fallback 旧记录复活。
- Repair 持锁期间同 key Delete 为 `busy`；Delete 成功后再做 Repair 不复活。
- 每组 selected members 的 owner marker 清理后不存在 abandoned lock；除了故意
  SIGKILL 的外部 spool，member namespace 无临时文件。

这些是**非事务的多成员提交边界**，不是“所有成员原子成功”。Delete 的部分 tombstone
仍以 tombstone 优先支持清理；不同 live record 则 fail closed。读取不再按首个有效记录
静默选择，恢复必须有运维明确选择的权威副本。

## 压缩、去重、SIGKILL 与 EC FUSE

RAID5 和 EC 各用真实 `fs/chunk` 子进程写入 2,228,233-byte 可压缩正文：

- gated Put 选择 gzip，`stored_size=14,817`；原始 SHA-256
  `696320d44a7a8859c3863aedc0a38ac2dac4305b27e15f29bf577a3cc85f88dd`；
- 持有 owner marker 时并发重复 raw Put 为 `busy`；
- 之后的 gzip/zstd 重复 Put 都解析到同一 gzip winner/ref，物理 member tree 不变；
- 丢失一个成员后 chunk 解码读回 SHA 相同，Repair 后再次读回相同；
- RAID5/EC 的真实 SIGKILL 持锁 Writer 留下 32-byte marker，后续写为 `busy`；
  错误 fingerprint 删除被拒，正确 fingerprint 条件清理后写入和读回成功。
  marker 无 TTL/owner 身份，这仍是停写维护边界，不是在线 takeover。

EC 还启动真实产品 FUSE（6 成员、4+2），在 FUSE 写中途放行直接 Array Writer，
两者操作窗口实际重叠：`direct_mutation_started_at 23:10:21.524363Z <
fuse_io_finished_at 23:10:21.538416Z`。FUSE 文件 9,437,189 bytes，直接对象
5,242,897 bytes；卸载后 final/unmounted verify 均为 4 objects、14,680,086 bytes，
entry SHA 映射完全一致；重挂 SHA 等于原 FUSE payload。FUSE daemon 最终停止，
mount 和 TCP listener 均为 0。

## 终态与残留

`status=pass`、`failures=[]`、matrix errors 为空；artifact integrity/source stability
均 true。`cleanup_terminal` 为 mounts=0、owned processes=0、background children=0、
active cap1m=0。所有 FUSE helper、Repair、Writer 子进程均已停止。

唯一 member 外残留是 RAID5/EC 故意 SIGKILL 场景的 spool：

- RAID5：4 个文件、3,407,179 bytes；
- EC：7 个文件、4,194,611 bytes；
- 其他六布局：0 个 spool 文件。

这些文件在 member namespace 外，保留作 crash 证据；它们不是活跃锁或未清理子进程。

## 异常观察与不宣称项

一次使用完整 `compactfs new` 的匿名 preflight 在故意移除成员期间，后来启动了 core
后台 metadata backup；最终 verify 报：

```text
metadata/backups/9398.../20261122T230227...db: array members unavailable
```

该对象只有主成员 record 和一个主成员 part，Repair 13/14 后失败。随后单独新建的
metadata backup probe 只产生一个完整 `metadata/backups/...` 对象（20,480 bytes），
verify 为 1 object/`ok=true`。因此当前能确认的是：后台 metadata backup 的生命周期
与“直接改成员目录”的故障注入不隔离，可能污染直接 Array 对象集合；这**不是**已复现
的 RAID/EC 并发数据破坏或 Repair/Delete 复活 bug，也不能静默忽略。正式矩阵改用
`new --config-only` 加 helper `backend.NewArray` 初始化直接 Array 卷，EC FUSE 显式
`--metadata-backup=false`，避免把该后台对象混入结论。该路径仍需独立产品调查；
在确认前，不应让正常 core 后台备份与手工 member 失联注入重叠。

本报告不证明：

- 物理盘拔插、控制器/缓存故障、真实掉电或 torn write；
- 跨机后端、共享块盘、S3 条件路径或旧二进制/Afero Writer 混跑；
- 无 TTL/在线 owner takeover；`array lock remove` 仍只用于全停后的条件维护；
- 共享 partial stripe 原位更新；产品能力明确为不支持；
- 吞吐、性能或容量；本轮是功能/正确性测试；
- TCP 动态端口；此路径没有 TCP 服务，`tcp_ports=[]` 是实际结果。

结论：在 `766eae3` 产品代码、Linux Local 目录成员、真实产品二进制和独立子进程范围内，
RAID0/1/5/6/10/50/60/EC 的“不同对象并发写、同 key/同 partial-final-stripe 几何
竞争 fail closed、丢成员期间写 fail closed、Repair 期间非冲突写、repair/delete 不
复活、丢 shard 读回、RAID5/EC 去重与 SIGKILL marker、EC FUSE 操作窗口重叠”均通过。
共享 partial stripe 原位更新是**不支持**的产品边界，不应被包装成通过。

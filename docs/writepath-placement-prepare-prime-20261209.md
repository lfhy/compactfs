# K=8 whole-file placement prepare 摊销：cold-slot capacity prime（2026-12-09）

## 结论

1. `docs/writepath-persistent-tx-attribution-20261209.md` 中
   “K=8 placement-tx/file≈1.004”是**测试 fixture 漏注册生产 native batch**
   造成的错误归因，不是产品稳态成本。生产 `cmd/server/ha.go` 一直注册
   `RegisterNativeBatch("placement", store.Apply, store.ApplyBatch)`。
2. 修正 fixture 后，同一三 voter、三 RF3 `backend.Local`、真实 bbolt
   fixture 的 K=8 稳态为：`authority-tx/file≈1.06`、`placement-tx/file≈0.16`、
   `raft-tx/file≈0.81`；真正剩余的 placement 固定成本是**冷启动时每个文件
   落入不同 volume hash slot 的独立 allocate 事务**（生产几何 64 slots ×
   64 objects/volume）。
3. 新增 `Store.PrimePrepareVolumes`：在一次 ordered Authority range 内提交
   K 个 slot 所需的 volume seal/create 突变，只预留容量，不创建 Prepared
   plan、upload ID、attempt ID、reservation、lease 或 descriptor 所有权。
   随后每个文件仍走原 scalar `Prepare`，独立检查冲突、取 reservation、
   绑定自己的 lease/fence/epoch/CAS。无 wire/卷格式变化。
4. 同一 HEAD 配对 A/B（单 writer、K=8、64 slots、cold start、32x×3 对）：

   | lane | files/s (3 次) | 中位 | ns/file 中位 | authority-tx/file | placement-tx/file | raft-tx/file |
   |---|---:|---:|---:|---:|---:|---:|
   | prime off | 201.7 / 202.7 / 199.2 | 201.7 | 4.958 ms | 1.488 | 0.371 | 1.234 |
   | prime on | 218.0 / 211.2 / 212.7 | 212.7 | 4.702 ms | 1.129 | 0.191 | 0.875 |

   中位吞吐 +5.45%，每文件耗时 -5.16%，placement-tx -48.5%，
   authority-tx -24.1%，raft-tx -29.1%。同一对运行中
   `proposals/file` 0.6172→0.4375、`proposal-entries/file` 2.617→2.617、
   `meta-commits/file` 0.250→0.250、`meta-syncs/file` 0.375→0.375：prime
   只消除 cold volume allocation 的独立 range，不改每文件 lease/RF3/native
   Sync。这是 cold-slot 一次性前缀的摊销，不是稳态吞吐资格。
5. 稳态 256x×2 对：off 228.2/229.0，on 235.4/228.9 files/s；placement-tx
   0.156→0.134、authority-tx 1.062→1.017。**不声明吞吐收益**，只记录结构
   性事务下降。
6. 8 writer × K=8、64 slots、cold、32x×3 对：off 279.3/286.6/282.4，
   on 280.7/272.6/282.5 files/s（中位 -0.6%，噪声）；placement-tx
   0.156→0.135，p99 中位 51.66→48.76 ms。该 lane 的
   `proposals/file` 0.617–0.692→0.676–0.713、`proposal-entries/file`
   2.617–2.692→2.697–2.735、`meta-syncs/file` 0.672–0.713→0.720–0.761，
   差异均在 run-to-run 噪声内且没有下降；并发 lane 的尾延迟由 Data
   admission/RF3/GC 主导，**不声明吞吐或尾延迟收益**。

## 实现

`fs/cluster/placement/prepare_batch.go`：

- `PrepareVolumeRequest{Key, Descriptor}` 只描述“哪个 slot、需要多少
  objects/bytes”，没有调用方身份或 reservation。
- `PrimePrepareVolumes` 校验 descriptor/namespace，按与
  `allocateVolume` 完全相同的
  `xxh3.HashString(scopedKey) % DataVolumeSlots` 分组；对每个 slot：
  - 现有 active volume 能容纳整组（objects、encoded bytes、replica
    free bytes、pending）则跳过；
  - 否则 seal（带 `VolumeExpected` CAS）并创建一个新 volume；
  - 所有突变按 slot 排序后作为一条 placement batch range 提交。
- 提交路径复用 `PublishBatch` 的
  `operationMu.beginCommit`、`publicationAdmission` 和普通
  `indexMutation` version/identity/expected；native `ApplyBatch` 一条
  bbolt Tx + 一次 Sync，成功后才发布 RAM 路由。
- 任何 **提案前** 的校验/容量/成员几何拒绝都返回
  `ErrPrimeUnsupported`（可同时 `errors.Is` 内层原因），调用方必须回退
  标量路径；没有突变或 reservation。提案后的错误仍原样返回，避免把
  indeterminate 结果当作可重试的“未发生”。
- `len(mutations)<=1` 时不额外提交：单个 scalar allocate 本来就是一或
  两个突变，prime 无法摊销，保留原路径。
- 失败/放弃的 batch 可能留下已提交的空 volume；它们仍是该 slot 的合法
  active volume，后续 Prepare 会复用，不产生 descriptor、mapping 或
  lease，也不改变确认边界。

`fs/cluster/files/direct_begin_prepare_batch.go`：

- K>1 时在 per-item loop 前构造 prime 请求并调用
  `prepareVolumePrime`（生产即 `Store.PrimePrepareVolumes`）。测试 seam
  只用于关闭/注入 prime，不进入 wire 或卷格式。
- `ErrPrimeUnsupported` 静默回退；其他错误按原 RPC 失败处理。
- K=1、重复/非法请求、session 失效、plan 槽位不足等都在 prime 前完成
  校验或跳过 prime。

## 测试

`fs/cluster/placement/prepare_batch_test.go`（真实 bbolt + 测试 batch
committer）：

- 一条 range 提交 8 个 slot 的 volume 突变，随后 8 次 scalar Prepare
  得到 8 个独立 UploadID，且不再分配 volume。
- 单对象几何返回 `ErrPrimeUnsupported`，不提交、不破坏标量冲突。
- 无 batch committer 时 no-op。
- 超限/foreign descriptor 在突变前拒绝；一个坏成员只让 prime 回退，
  其余 sibling 仍能独立 Prepare。
- `publicationAdmission` 拒绝时零突变；恢复后同一请求成功。
- 两个并发 prime 各自成功，16 次 scalar Prepare 无额外分配。
- 模拟“native 已 Apply/Sync 但调用方收到 indeterminate”：重启后 volume
  前缀仍在，scalar Prepare 不重新分配。
- 成功 prime 后重启，volume 前缀与独立 Prepared 所有权保持。

命令与结果（HEAD `5fb329a1`+本提交工作树，`CGO_ENABLED=0 GOWORK=off`）：

```text
go test ./fs/cluster/placement -count=1                     PASS 15.328s
go test ./fs/cluster/files -count=1                         PASS 135.410s
CGO_ENABLED=1 go test -race ./fs/cluster/placement \
  -run TestPrimePrepareVolumes -count=1                     PASS 1.117s
CGO_ENABLED=1 go test -race ./fs/cluster/files \
  -run 'TestDirectBeginPrepareBatchPrime|TestCreateDataWriteCloseBatchThreeFilesTwoRanges' \
  -count=1                                                  PASS 4.863s
go vet ./...                                                PASS
go build -trimpath -o bin/compactfs .                       PASS
```

第一次 `go test ./...` 在并行包压力下有一个已知并发敏感的
`fs/cluster/authority.TestProductInitializationCaptureStrictProtocolAndBounds`
失败（`product initialization owner generation differs`）；该测试单独运行
PASS 0.465s，整个 authority 包单独运行 PASS 148.999s，紧接着默认并行度
完整 `go test ./...` 重跑 EXIT=0（authority 151.790s）。原始失败与重跑日志
分别保留在 `go-test-all.log`、`go-test-all-2.log`，没有删除或弱化该测试。

`fs/cluster/files/direct_begin_prepare_prime_test.go`（真实三 voter +
三 RF3 Local、64 slots）：

- K=8 批量 `CreateDataWriteCloseBatch`：恰好一条纯 volume prime range
  （≥2 个 slot 突变），加 create+lease 与 publish 两条原 range；8/8
  `durable_closed` 并逐文件读回。
- K=1 不调用 prime；重复 name 批次在 prime 前失败。
- 两个并发 K=4 批次各自恰好一条 prime range，8/8 durable/readback，
  per-file 所有权不变。

## 证据与边界

原始输出：

- `/srv/compactfs-xfs/disk4/mw-batch-prepare-20261209/bp-final-prime-paired-32x.log`
- `/srv/compactfs-xfs/disk4/mw-batch-prepare-20261209/bp-final-prime-steady-256x.log`
- `/srv/compactfs-xfs/disk4/mw-batch-prepare-20261209/bp-final-prime-w8k8-32x.log`

所有数据写 disk4 隔离目录，fixture 子目录自删；未触碰 `/data1`。

仍是同宿主、进程内 Raft link、HTTP loopback、真实 bbolt/Local Data 的
控制面证据，不是跨机、物理掉电、24h 保持或正式性能资格。未完成：

- 产品多进程 CLI/ELF 的 K=8 cold/steady A/B；
- 32 writer 及生产 `MaxPlans=64` 全矩阵；
- 跨机网络、物理掉电、24h retention、正式性能审计；
- 稳态剩余瓶颈：每文件 writerlease/begin 事务、Data RF3 HTTP 与 GC，
  不是 placement prepare。


# Authority native range + WAL-only suffix kernel（2026-12-09）

本记录覆盖一个**尚未接线**的 Authority 内核原语：允许一条完整的 native domain
range 后面紧跟一段 WAL-only batch run，在同一个 Authority completion 中提交。
它是把 create/direct plan 的 writerlease 释放并入 `placement + namespace` 发布
range 的必要前提；当前产品路径仍使用原来的两域 native range，proposal 数和性能
没有变化。

## 1. 为什么需要它

生产 Meta 现有的发布范围是 placement → namespace：

```go
authority.RegisterNativeRange(clusterstore.SnapshotDomain, "namespace")
```

它把两个 native domain 的 journal 事务合并成一条，但每个 domain 仍然执行自己的
Apply/Sync。写路径剩下的独立 proposal 是 create/direct plan 的 writerlease
release（cleanup worker 单独发一条 WAL-only 提案）。

要把 release 与 publish 合并，需要在同一条已排序 range 的末尾追加一条
WAL-only release 命令。原有 `RegisterNativeRange` 明确拒绝 WAL-only domain，
而 `RegisterNativeWALSuffix` 只支持“一条 native command + WAL run”。都不覆盖
“完整 native range + WAL run”。

## 2. 新原语

`fs/cluster/authority/native_range_wal_suffix.go`：

```go
err := authority.RegisterNativeRangeWALSuffix(
    []string{"placement", "namespace"}, writerlease.Domain)
```

约束：

- weighted、pre-consensus、显式、不可变注册；HashiCorp 和 paired 保持原路径。
- native pattern 必须是 2..63 个唯一的已注册 native domain，至少一个有
  native batch；WAL-only domain 不得出现在 native pattern 中。
- suffix 必须是已注册的 WAL-only **batch** domain（`RegisterWALOnlyBatch`），
  只能出现在 range 末尾，至少一条。
- 与 `RegisterNativeRange`/`RegisterNativeWALSuffix` 共享 first domain 时拒绝注册，
  避免同一首域出现两个不可区分的 pattern。

匹配只接受 fresh、连续、哈希链正确、总长 ≤64、没有 migration-fence 控制命令的
完整 range；其他形状回退原有 scalar/前缀兼容路径。

apply 顺序：

1. 整个 range 作为一次 committed/Pending journal 事务写入；
2. native runs 按原顺序执行 batch/Apply 和各自 Sync；
3. 只有 native 全部成功后，才对 WAL 尾部执行 Stage/StageBatch；
4. 一条 Authority 事务把 native + WAL 的 Applied 前缀一起推进，随后才发布
   staged RAM。

失败边界：

- native 失败：不发布任何 Applied 前缀，整个 range 保持 committed/Pending，
  普通幂等 scalar Apply 重放（native 可能已提前，允许）。
- WAL stage 失败：native 前缀已经持久，发布 native Applied（`Pending=true`），
  尾部保持 committed/Pending，重放走 scalar 路径，staged RAM 不发布。
- 完成事务失败：同 WAL stage 失败，已成功的 native 前缀不被撤销。

没有 native Sync、Raft command、wire format 或 snapshot format 变化。

## 3. 测试

`fs/cluster/authority/native_range_wal_suffix_test.go`（真实 Authority bbolt +
两个真实 native bbolt domain + WAL-only batch fixture）：

- 注册：非法 native/WAL 组合、重复注册、first-domain 冲突、active/unsupported/
  closed 全部拒绝。
- `K1/K8/K62` × opt：opt 下一次 Authority 完成事务（2 tx）覆盖 2 native + 62 WAL；
  非 opt 走原路径（5 tx）；两个 native db 各恰好 1 次事务；WAL 只发布一次；
  journal 原始命令字节不变；Applied/DomainApplied 全部推进。
- native apply 失败：prefix=0、整条 range committed/Pending、WAL 不发布；
  清除故障后 scalar 重放成功。
- WAL stage 失败：prefix=native 长度、native Applied 已发布、WAL 未发布且
  Discard 一次；清除故障后 scalar 重放成功。
- 不合格形状（native-only、WAL 在中间、WAL 后又出现 native、错误 WAL domain、
  65 条超限）全部不匹配，回退兼容路径。

`go test ./fs/cluster/authority -run TestNativeRangeWALSuffix -count=1` PASS
0.107s；完整 authority 包、全仓 test/vet/build 见提交记录。

## 4. 仍未闭合（明确标记）

- 没有产品调用方；生产仍是 `RegisterNativeRange(placement, namespace)`，
  release 仍是独立提案。proposals/file 不因本提交下降。
- 接线前需要：writerlease v3 在 fence 前进/记录已被清空时的“已满足”语义，
  否则 leader change 会让 release 的失败污染整条 publish range。
- 需要 Files 在 publish dependency 中携带 exact release、成功后抑制 cleanup
  worker 的重复释放，并证明 namespace 冲突时 release 不生效、range committed
  后崩溃重放只删一次。
- 需要全员 capability/manifest 门禁（旧二进制不认识 v3 事件）。
- 完成后才能重跑 8/32 writer A/B；跨机、掉电、正式性能仍是外部阻塞。

## 5. 2026-12-09 追加：与 native range 共享前缀

生产同时需要两种形状：带 writerlease v3 尾的
`placement→namespace→writerlease`，以及没有 release 的普通
`placement→namespace`。`RegisterNativeRangeWALSuffix` 现在允许与一个逐项相等的
`RegisterNativeRange` 前缀共存，注册顺序任意；首域相同但前缀不等仍然拒绝。
`applyWeightedBatch` 先尝试 mixed matcher，因此：

- 带 WAL 尾的 range 进入一次 Authority completion 的 mixed 路径；
- native-only range 不匹配 mixed（`sawWAL=false`），继续走原 native range 路径，
  不会因为 release 门禁未通过而退化成两条 proposal。

新增 `TestNativeRangeWALSuffixSharesRegisteredNativePrefix` 覆盖 native-first /
mixed-first 两种注册顺序，并断言两种 range 形状各自只匹配自己的 matcher。

同时修复 mixed apply 的分割缺陷：原实现用 native domain 个数作为 `split`，只对
“每个 native 域恰好一条命令”成立。batch close 的 K 个 placement 命令会把第三条
placement 误归入 writerlease suffix，staging 会以 `unsupported writerlease event`
失败并留下 committed/Pending range。现在 `split` 从尾部连续 WAL 域反推，native
prefix 可包含任意条数的同一 native run；新增
`TestNativeRangeWALSuffixSplitsMultiCommandNativeRuns`（3×primary + suffix +
2×WAL）验证 native batch count、WAL publish 一次与 tail sequence。
仍无产品调用方；wire、卷、Sync、Raft 命令未变。


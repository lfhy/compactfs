# HashiCorp 完整 seed-history 本地验证（2026-12-04）

本步新增 `Authority.VerifyHashiCorpSeedHistory`：在原 fresh leader/native/durable 的同一窗口，额外要求真实 index=term=1 的 seed snapshot 与调用者原 source 完全相同，并证明其后每条实际 Raft 日志连续保留、没有 migration install/clear。**首轮普通测试真实 FAIL 原件保留；v2 普通/race和主树五门禁全部通过。本地验证这一步完成，整体迁移验收仍 OPEN。** [机器记录](hashicorp-seed-history-verification-20261204.json)保存实际 source/ELF/log/门禁证据。

基线为 `cc8369779e0e1fbbadbea40dc59c46c334606667`。本步只有本地 Go API，没有新增 RPC、CLI、serving 权限、运行默认配置或磁盘/wire 格式，也不是性能矩阵。

## 实现与边界

入口位于 [hashicorp_seed_history_verification.go](../fs/cluster/authority/hashicorp_seed_history_verification.go)，[hashicorp_durable_verification.go](../fs/cluster/authority/hashicorp_durable_verification.go) 只增加单次私有 hook。接口返回显式 v1 的 `HashiCorpSeedHistoryVerification`，包含原 `Durable`、新 `History` 与整体 SHA；原 native/durable v1 契约和字节结构保持。

```go
verification, err := a.VerifyHashiCorpSeedHistory(ctx, originalImage, raftstore.ObservationLimits{
    Records: 65536,
    Bytes:   64 << 20,
})
```

调用仍经过原 fresh ReadBarrier/FSM future、Authority gate、`raftApplyMu`、完整 journal/native 重建和 owned `ObserveDurableState`。新 hook 使用同一份已收费 store/snapshot 观察，不再打开另一份数据库或另采一份窗口；末尾 leader/term/完整 frontier 复核不变。错误（含取消、预算或窗口变化）返回 wholly zero，不能用失败中的局部摘要授权。

严格条件是：

- 真实已发布 snapshot 的 index、term、configuration_index 均为 1；metadata/envelope、producer/peer/static group、CRC/大小/文件稳定性经原 observer 校验，完整 payload SHA 等于原 source bytes。
- source 的 Fence/FenceControl 和当前 terminal fence/control 均为 nil；index2 到 `Last=Commit=Applied` 的每条实际日志连续存在。较新恢复 snapshot 无法填补任何历史缺口。
- 任一 post-seed migration install 或 clear 都拒绝，包括 install→clear 的最终未 fenced 状态。应用命令仍精确匹配完整 journal；原空 Noop/Barrier、正确静态配置、legacy/versioned command、commit/abort 和 exact current-head duplicate 兼容保留。

这允许普通业务 tail；它不是 init-only/effects 分类。原 `VerifyHashiCorpDurableState` 可在合法 compaction 后恢复当前状态，新接口会因原 seed 或中间日志缺失返回不可用；本步不调整 retention、不补造快照/日志或修复控制记录。

`History` 保存 seed ID、producer pair、原 source 与 metadata/state SHA、endpoint 以及 command/configuration/noop/barrier 数量。`LogsSHA256` 绑定 summary（自身 digest 省略）和完整有序 `raft.Log`，包括 Data、Extensions、AppendedAt。它是本地字节摘要，不能当跨成员共识摘要或签名；计数不包含 seed index1 的 configuration。

## 预算、来源与运维

共享 mandatory 上限仍为 65,536 records / 64 MiB raw bytes，source、Authority journal、domain markers、store 和所有 snapshot/inventory 原始读取在 decode/copy 前收费。新 hook 不重读 raw。ctx 不能保证打断 kernel/bbolt/mutex 等待或忽略 ctx 的 native callback；调用可能因并发 proposal/barrier/retention/compaction 失败，需要外层重新选择完整窗口。

本地调用者必须提供完整原 image 和非零预算；缺失历史只能记为 unavailable，不能用最新 snapshot 或拼 head SHA 推断。缺少 seed/连续区间使用 `ErrSeedHistoryUnavailable`，检测到控制使用 `ErrSeedHistoryControl`；原 native/durable 严格失败保留原错误，不承诺统一重写错误类型。生产没有新启动参数或管理端点。

seed 之前的历史仍未知；retained index1 anchor 不证明最初 staging 原文件从未被替换。snapshot producer 仅按配置绑定，可是其他 known target 成员，不能与 receiver 或 weighted source producer 混同；配置/CRC/SHA 不构成生产者签名或认证证明。单成员本地观察也不产生 all-member、never-served、activation、release 或 serving 权限。

## 首次实测失败（原件保留）

`unit-qa-v1/normal` 实际退出 1，外部 monotonic wall 为 **5.267306s**。唯一失败叶为 `TestSeedHistoryIndependentSeedRetentionAndLogCoverageFailClosed/retain-1`：旧 durable 正控返回 `durable FSM snapshot payload is no longer available`。该 fixture 的 FSM watermark 仍引用 index1 seed snapshot，而 retain=1 的真实 snapshot retention 已将其删除，因此旧恢复正控本身不成立；没有放宽原 guard 或把失败改写为新接口成功。

原日志中单/三 voter、实际 install→clear 与 compaction、retain4 实际 gap、其余输入边界叶已运行并 PASS；**整轮 normal 仍是 FAIL**。源码清单、原 ELF、log、RESULT 见机器记录的 `dynamic_tests.initial_attempts`，包自身约1.635s不得混作外部5.267306s。

Root 在 retention 场景创建快照前加入一次真实 namespace Commit，以建立原 FSM command anchor 和合法 snapshot 恢复正控。生产规则、原 native/durable guard、旧正控和新历史拒绝断言均保留；修复后 candidate-v2 的私有普通/race 均实际退出0。原 v1 源只归档失败，不作为最终执行来源。

## 真实测试与门禁

新 [独立回归](../fs/cluster/authority/hashicorp_seed_history_independent_linux_test.go) 已使用实际 root-set/seed 发布、同一测试进程中的单/三 mTLS voter、显式 deterministic 三个 toy-native 域（source Last=3）运行。v2 普通/race 各4个 top-level 测试、14个具名子测试均 PASS；每轮6个 fixtures 累计8个 voter运行、6条cleanup均断言成功并累计重绑8个owned端口。这不是8个产品OS进程，也不授予生产native或operator source-drain资格。

四个 top-level 分别覆盖：(1) 单/三voter真实业务tail、seed/full-log SHA（含 Extensions）、ownership及follower/majority拒绝；(2) 实际install→clear，clear index9，真实compaction后first log16，旧durable恢复正例而新接口仍拒绝；(3) retention1删除seed与retention4保留seed但两者first log8，旧最新base恢复正例，而新接口均不可补推历史；(4) 10个输入/预算/取消/source替换/真实committed malformed command拒绝子叶。

最终执行与主树的3份源码逐字节等于 `root-candidate-v2`：两份production与一份新测试。完整输入为1,687个Go/module文件（BASE1,685 +2新文件、1已存在文件修改）；源码清单、实际ELF与log引用见机器记录，不以未执行的初始私有草稿冒充最终来源。

| 验证 | exit | 秒 |
| --- | --- | --- |
| 新独立回归 normal（私有实际 overlay） | 0 | 5.312548 |
| 新独立回归 race（私有实际 overlay） | 0 | 13.219900 |
| 六个受影响包普通测试（含原 Meta/Auth 产品 opt-in） | 0 | 99.838975 |
| 相同六包 race（含原产品 opt-in） | 0 | 196.511193 |
| go test ./... | 0 | 113.756020 |
| go vet ./... | 0 | 1.664963 |
| go build -trimpath -o bin/compactfs . | 0 | 4.072030 |

普通命令固定 `CGO_ENABLED=0 GOWORK=off`，race 为 `CGO_ENABLED=1 GOWORK=off`；表中秒数为外部monotonic wall，不能混作包自身duration。五条主命令均已独立执行完成，全部输入在每条前后逐 SHA 核对未变。实际命令、完整Go/module输入、source/ELF/log及原始失败均见机器记录。实际测试和证据只位于 disk2/disk4 隔离目录，不涉及 `/data1` 或 engine2。

whole-target verified proof、effects+control 联合 consumer、原 coordinator activation 后 raw raft.db 读回冲突、release_pending 完整推进、fenced rollback、正式文件性能/old-current、跨物理机和物理掉电仍 OPEN。本步不输出性能数据，也不宣称整体 Multi-Writer 验收完成。

原产品资源独审复核四变体26次child launch、按变体去重30次端口重绑、14份member capture、12份原计划grant和72份history观察，无owned进程残留。新unit每轮6fixtures/8voter实例/8端口重绑为测试内实际断言和日志，跨两轮16次观察不表示16唯一端口；不混入产品子进程计数。

# Create/prepare 入口 Gate 折叠筛选：未采纳

固定三对 A/B 的 timed 吞吐变化为 +4.421567%、+2.985007%、−0.798723%，中位 +2.985007%，低于事前声明的 5% 门槛。结论为 **NOT_ADOPTED**。候选已完整归档并撤回，生产入口仍执行原 Gate；不追加轮次取得 PASS。Raft 漏唤醒修复已独立提交于 `a1b527ef`。

[机器摘要](files-create-prepare-gate-screen-20261203.json)记录原始证据路径、大小、SHA256、源码与 ELF 绑定。没有提交凭据、profile、数据库或运行数据。

## 候选与失败记录

基线为干净 `a1b527efe4c3ca91c1933f9e396fd27ade0d46b4`。私有候选仅在 Files `entryGateFolded` 为 `direct.create_data_with_lease_begin_prepare` 增加已有前置条件：配置了 `CreateLeaseAdmission` 且 create/prepare 能力完整时，复用 create 准备前及实际 range 内的两次 generation admission，省去 dispatcher 的一次 Gate。原 begin/prepare 中间 Gate、签票 fresh view、canonical 分支、role/recovery/RequestAdmission、两段 Authority range、四条应用命令、native Apply/Sync、RF3、Lease/Fencing/CAS 与最终 Close 保持。

隔离 `fused-fold-draft/FREEZE-v2.json` 绑定完整 1,635 个有效 Go/模块输入（基线加一份新测试），普通与 race 相同。生产候选 SHA256 为 `fac73435422ab6f4429bcd5fc03d873dd4a78d05b1b924b3183ac4550407b49d`，最终 patch 为 `75a29323cbef9777d4e7fd465196ecc96f2eb53eb3a9dc75f40a767ab23aa03b`。

首版测试错误地把临时 upload plan ID 与持久 descriptor object ID 比较，旧/新都真实失败。v1 源码和日志保留；仅修正新测试为完整 scoped descriptor、引用和实际三个 Data 副本读回比较，生产候选未变。修正后的旧源码 exit 1：两个完整写入/RF3/读回/Close 子例均通过，唯一最后优化计数为 Gate `[2 2]` 而非期望 `[2 1]`。这是优化计数负控，不能称旧代码安全缺陷。

最终候选普通测试 71 个顶层用例通过，29.349066 秒；race 同 71 个通过，34.304815 秒，无 race 报告。新用例覆盖两次 admission 拒绝前零持久切入、原两 range/四 payload、RF3/Close、能力缺失/nil/CDC/fallback 与 canonical fresh Gate。它在单进程内运行真实 HTTP 三 weighted voter 与三 Local Data，没有产品 generation failover、跨机或掉电资格。

## 固定 A/B

事前 `PLAN.json` 声明三对 AB/BA/AB、每分支每对 warm 8 + timed 256，共 1,584 文件。两套全新产品集群各为三 weighted Meta、三 RF3 Data、Auth、Gateway，共享同一原版 SDK ELF。raw 4 KiB、chunk 1 MiB、backend Sync、proxy、c1、GOMAXPROCS=2、GOGC=200；全部文件完整读回，新增 RF3 路径逐字节 SHA 校验。没有额外 CPU/trace profile，原 harness 进程/网卡采样器两边保持一致。

| 对次/顺序 | 基线 timed ops/s | 候选 timed ops/s | 变化 |
| --- | ---: | ---: | ---: |
| 1 / AB | 171.446767 | 179.027400 | +4.421567% |
| 2 / BA | 182.368014 | 187.811712 | +2.985007% |
| 3 / AB | 185.791268 | 184.307310 | −0.798723% |

2/3 为正，中位未达 5%，按原规则拒绝。每分支全部 792 文件均为实际 `combined/durable_closed`，总计 1,584 次完整读回、0 failures；两分支 checksum 相同。每个 Data 有 792 payload + 792 descriptor，六个 Data 的相对路径、大小和内容一致。启动及固定健康检查保持同 leader `meta-1`/term 1、三个 voter ready。

基线产品 SHA256 为 `253dbd7b92c4d0f79130485e23ac7ce39c3c09eaf3b55d49fd00fd61067cf096`；候选为 `5b3c362783ec5658b950ae205df57e1d1b70ba7814f74613b798bcb2f0a75bab`（相同 HEAD 加三个实际未提交文件）；共享 SDK 为 `616f14c06e0250ab7afaefba5b3072d815c8f893a9bd9bbda912f5450b00bef9`。dirty 候选不是已提交干净产品。

独立矩阵预算事前冻结为 `1584 × 512 + 100000 = 911008 < 1000000`，包括持久覆盖写、瞬态发布路径、逻辑 API/readback 余量及两集群启动/后台/关闭预留。按用户澄清，每个独立矩阵计数，历史账本不改。预算依赖本次成功、稳定任期、首错停止、无自动重试重跑协议，不是任意故障下的数学上限。静态预算审查绑定较早 driver；`PREFLIGHT-BINDING.json` 单独绑定最终 `8d58b44a…`，之后仅补实际空间检查与同启动 leader/term fail-fast，未扩大矩阵或写入预算。

唯一执行 `attempt-v1` 的 live 窗口 23.300318 秒。28 个自有进程（16 服务 + 12 writer）全部 exit 0、进程组无残留；16 个端口均重新 bind 并关闭。没有追加 benchmark。

## 独审、归档和主树验证

唯一 `ONE-AUDIT.json` SHA256 为 `d14d39cb542b40ea3b43caadf3ee33ddad63dd48d762063023970b7794f181ff`。独审核对 68 个已绑定 artifact，从原 worker 纳秒重算结果，调用两种既有只读 helper 各分支一次；没有启动产品或重新编译 Go。42 个 DB 读取前后字节 SHA 相同。每分支 31,730 保留 KV、每 Meta Authority 3,265/Raft 3,266（含一条 noop），应用链与 namespace/placement 水位一致。

保留 KV 和 bbolt Tx.ID 是停机观察，不等于历史覆盖 Put 次数、每 API 事务数或完整预算证明；停机分库视图不构成在线分布式快照。首个私有审计尝试误将 stage 聚合 checksum 与原 worker checksum 直接比较，按实际 harness 的 `SHA256(concat(worker hex strings))` 修正审计器后完成；产品记录和 workload 未改、未重跑。

候选完整三文件、patch 及新增未提交测试留存 `withdrawn-source`；`WITHDRAWAL.json` 证明所有 1,634 基线 Go/模块输入恢复，既有测试没有删除。恢复后必需检查使用短 `TMPDIR=/srv/compactfs-xfs/disk2/sp.ggqk5zpa`、`GOWORK=off`、CGO=0：

| 检查 | exit | 秒 |
| --- | ---: | ---: |
| `go test ./...` | 0 | 1.832747 |
| `go vet ./...` | 0 | 0.527527 |
| `go build -trimpath -o bin/compactfs .` | 0 | 1.323352 |

这次恢复复用了 Go 测试缓存，不能称全量重新执行；前一独立修复的真实 affected normal/race 与完整全仓命令结果（未改包可命中缓存）见[Raft 记录](raft-read-peer-retirement-20261203.md)。本步只有文档和证据摘要，无已采纳新接口、配置、默认值、格式或持久化保证。原始证据位于 `/srv/compactfs-xfs/disk2/cpfs-fused-gate-screen-20261203-zpnbmkv5`；隔离正确性草稿位于 `/srv/compactfs-xfs/disk2/cpfs-sdk-current-profile-20261203-c31seo5o/fused-fold-draft`。不触碰 `/data1`、用户服务或 engine2 worktree。

正式当前 HEAD 旧/新性能差距仍 OPEN，本轮不能与历史百分比相加。下一步独立检查 linked-file Close 拓扑锁竞争，或用已有 Meta/Data runtime trace 查找持久 I/O 关键路径。HashiCorp 产品 initdone/全成员转换证明/持久 release intent/部分授权重试/fenced rollback、RAID/EC 在线重建写入、跨机与物理掉电仍需闭合。

# Files release/acquire 合并与固定诊断 A/B（2026-11-29）

六个原始 case 均退出 0；[独立审计](/srv/compactfs-xfs/disk4/cpfs-release-acquire-screen-20261129.DTazGk/screen-audit.json)为 `ADOPTABLE_DIAGNOSTIC_SCREEN`，692/692 检查通过。c1 paired median **+10.744821906%**，3/3 正向；c8 median **+14.000828821%**。原门槛 c1≥5% 且至少2正、c8≥−5% 未改。本步采用该候选并接入 weighted Meta Files，**不关闭原正式 old/current 20.5397 倍写差距**。

## 实现与使用

[`lease_turnover.go`](../fs/cluster/files/lease_turnover.go) 复用原单 cleanup worker，至多交接一批64个已完成计划的精确 token。只在本机短锁内转移所有权，Authority 调用在锁外；分布式裁决仍由原 Authority 共识完成。原 MaxPlans permit 与 releaseWG 归 worker 保有，直到借用 callback 返回；不增加 worker 或无界队列。

[`direct_begin_operation.go`](../fs/cluster/files/direct_begin_operation.go) 通过新的 `ServerConfig.AcquireAfterRelease` / `LeaseAcquireAfterRelease` callback 调用既有内核 [`Manager.AcquireAfterRelease`](writerlease-acquire-after-release-kernel-20261129.md)。旧 cleanup 与新租约只在同一个 Authority serialized prepare 中规划，经原 quorum、同步 WAL、Apply 后发布；使用既有 v1 acquire Remove，不改卷、快照、wire 或 reader 格式。

旧 cleanup 的5秒期限不延长，保留最后1秒供独立 flush；空闲、满64批、容量紧张、append、Quiesce、Close 沿原独立清理尝试。新旧 context 取较早期限；确定失败把旧 token 交回原 worker/原 context，新 caller 不等待独立清理。unknown/panic 不自动重放旧 batch；可识别的可能提交新 token 交原 defer 做 best-effort exact cleanup。Authority 自身已提交的 decision 可在 unknown 返回后继续 Apply。Close 先 join RPC 再 seal/wait，超时保留 owner 和 storage；Quiesce 等待已准入 mutation pin，允许旧准入完成。

[`metaNamespaceScope`](../cmd/server/namespaces.go) 仅在 weighted Meta 激活时，把同一 manager 的 callback 与 immutable term/Activation scope 带入默认及动态 namespace；原 fresh generation Gate 和 native commit admission 保留。普通 `server meta` weighted 组装自动使用它；HashiCorp/paired、nil callback 保持原路径，legacy append 仍 scalar。SDK 自行组装 ServerConfig 时，callback 必须与 Leases 为同一 durable batch manager，只读借用 records，返回前结束对借用切片的访问。

FUSE、Afero、NBD 共用 Files direct client，无新 CLI/TOML 或导出参数；确认边界与现有 backend Sync 相同。常规构建/服务配置方法沿用 [部署说明](multiwriter-environment.md)，不需要迁移现有卷。

## 数据与方法

| Pair | 并发 | baseline ops/s | candidate ops/s | paired gain |
| --- | --- | ---: | ---: | ---: |
| 1 | c1 | 112.199098841 | 125.808425821 | 12.129622360% |
| 1 | c8 | 142.454679429 | 153.200720014 | 7.543480234% |
| 2 | c1 | 118.851221267 | 130.015599985 | 9.393575093% |
| 2 | c8 | 157.824253029 | 182.133090130 | 15.402472455% |
| 3 | c1 | 118.151824644 | 130.847027781 | 10.744821906% |
| 3 | c8 | 159.614630573 | 181.962001772 | 14.000828821% |

吞吐按每个 worker 原始 `measure_start_unix_ns` 的最早值至 `measure_finish_unix_ns` 的最晚值复算 `1000×1e9/(finish−start)`，以上仅展示时取小数。固定顺序 candidate→baseline、baseline→candidate、candidate→baseline；每个新集群64 warmup，加 c1/c8 各1000个4KiB raw 新文件，分别完整读回1000文件并按原 SDK payload 逐字节校验、独立重算 SHA。六集群共12,000测量写入、384 warmup、12,000完整读回，零操作失败；最终 RF3 三份全部对象路径和字节 SHA 一致。未追加样本、未选择性重跑 case。

产品只替换 ELF；两 variant 使用同一个 baseline SDK/producer，仍为 `CreateData → WriteAt → Sync(true) → Close`。相同 `GOMAXPROCS=2`、`GOGC=200`、`CGO_ENABLED=0 GOWORK=off`，不 drop OS cache；backend Sync、fresh Gate、quorum、RF3及 native commit admission 保持。三等权 Meta voters（priority 100/80/60）、三 RF3 Data、独立 Auth/Gateway，均在 `pve30.ihep.ac.cn` 同宿主 loopback；2×Xeon Gold6336Y、96 logical CPUs、Linux6.12.0-211.73.1.el10_2、Go1.26.0。数据仅本次 disk4 隔离根。

## 真实命令与持久状态

下表为**每个完整 case、每副本**的停止态 journal；均含64 warmup、两次1000写、全读及关闭，不能分摊成单个 c1/c8 时段。

| 指标 | baseline（3对相同） | candidate（3对相同） |
| --- | ---: | ---: |
| 完成文件（含warmup） | 2064 | 2064 |
| Authority application commands | 10487 | 8426 |
| Raft committed application commands | 10487 | 8426 |
| Authority / Raft app commands per completed file | 5.080910853 | 4.082364341 |
| 全部 retained Raft records（含noop） | 10488 | 8427 |
| acquire commands | 2064 | 2064 |
| 独立 cleanup commands | 2064 | 3 |

每副本 Authority/Raft app commands 均少2061（−19.652903595%）；每个case三副本实数31461→25278，非 Tx.ID 推断。候选三对**每副本**移除的 prior-active-unexpired token 分别2059、2060、2061；三副本总数6177、6180、6183，expired Remove 全为0。baseline 两类 Remove 均0。前两对独立 cleanup 含既有 v2 ReleaseBatch（分别2条/1条 revoke），另外贡献2条/1条命令节省；不能把固定2061条下降全部归为新 acquire Remove。namespace commands4229、placement commands2129在两边各副本一致。

私有只读 reader 完整核 Authority/Raft chain、checksum、DomainApplied 与两 native marker，并重放所有 lease 事件。TTL由本次实际源码与命令组装绑定：cmd/server 无 PlanTTL 覆盖，NewServer 默认30s，writerLeaseTTL clamp后仍30s；逐条 `cut = new.Expires−30s` 与完整旧 token 前状态比较，保留 old/new ID、owner、epoch/fence/Expires及分类。三副本完整 lease replay一致；每边固定测量外6s live cleanup drain后停止，**六case三副本 final leases 全为空**，避免把末批未清理算作少命令。原 cleanup仍best effort，drain与本步统计不扩展文件 Sync 的确认边界。

## 来源、QA与预算

- 干净 baseline：`e8e70fd0515163a4e7b130f298a33421179f6d47`；实际 ELF clean VCS，候选同HEAD加已冻结8生产/3测试 Go 文件，实际 ELF如实标记 modified。完整源码、selected Go/assembly/syso/embed构建输入与实际进程 `/proc/exe` SHA、PID/PGID/starttime均在[baseline binding](/srv/compactfs-xfs/disk4/cpfs-release-acquire-screen-20261129.DTazGk/baseline-binding.json)、[candidate binding](/srv/compactfs-xfs/disk4/cpfs-release-acquire-screen-20261129.DTazGk/candidate-binding.json)及每stage owner sidecar。
- baseline source manifest SHA：`5bd0266008ea3323f872bed6d19c8e7859f8cfc73633ea6f46d10312145c2ee6`；candidate：`e145752be6b23c71a0ff8985faadc4ea790f26b43fbdf07ae3f6904acc5ccb4a`。
- baseline ELF SHA：`c6491c2b6459927812b868abe3df63605027a621abbd5d81af21a98529c92098`；candidate ELF：`40730ea290d9669487c51ac950585fe87c678234e2abde7b4e0ac3274caaa82f`。
- 共用 SDK ELF SHA：`eaac309ad83679231dcce7a6513535562f369392c18bc007aacce2338a964d38`。
- 原计划 SHA：`d31e91c4ff7f9fdea707c50794a8f6b2592288c4f9484f12f7393d759b26d11f`；[commands](/srv/compactfs-xfs/disk4/cpfs-release-acquire-screen-20261129.DTazGk/commands.json) SHA：`7a27ff6494f5107088d46722688fdc90f130a5914dac6cbd51f007ee43079f58`；audit SHA：`1c019a570d6d673f1d9fc4c480b510ee4a842558bb238de3728e3e6e28b19d5a`。
- 原 Files [correctness receipt](/srv/compactfs-xfs/disk4/cpfs-release-acquire-files-20261129.E1ccus/correctness-receipt.json) SHA：`54d25361c2908ce062cac6ab8f3e23b1f7242fd50f16c6b867b2ad580639f5b0`。已逐一核13文件manifest与实际命令/log SHA：全仓test-count1 60.201728s、affected race-count1 56.733010s、vet1.595596s、pure build2.521906s，均退出0；gofmt-l/diff-check通过。内核 old-v1 reader normal/race原证据与不变API/manager/stager字节绑定见 baseline binding。合入主树后的独立验证见下节；本步提交以 Git log 为准。
- 审计 cut 的保守累计数：所有ART regular files80,446 + 全部停止态bbolt leaf records531,210（含Meta Authority/Raft/native、Auth、Data）+逻辑写/全读记录24,384 = **636,040 < 1,000,000**。[最终账本](/srv/compactfs-xfs/disk4/cpfs-release-acquire-screen-20261129.DTazGk/final-budget.json)将审计 JSON、草稿和账本自身纳入后，为80,449文件 + 531,210物理KV + 24,384逻辑写/全读记录 = **636,043**；账本 SHA `579f9dc9ea32ed9b5de0d335951fdf897b2aba61137774d04f90cf3c5188377e`。每case启动前预留150,000，分项143,456，实际均未超预留；1200s active上限与退出后独占PGID/端口回收均验证。这里计数单位为文件/记录，非字节。

## 主树合入验证

合入后的11个 changed Go 文件逐一与冻结候选一致；完整1442项 Go/module inventory，canonical source SHA仍为 `e145752be6b23c71a0ff8985faadc4ea790f26b43fbdf07ae3f6904acc5ccb4a`。主树 `bin/compactfs` 的实际 SHA与测量候选完全相同，均为 `40730ea290d9669487c51ac950585fe87c678234e2abde7b4e0ac3274caaa82f`。

主树先跑受影响 normal，Files19.297s、cmd/server30.218s均退出0（该次输出在工具会话，未伪称另有原始重定向log）。随后串行执行以下检查，[完整 argv/env/exit/log SHA](/srv/compactfs-xfs/disk4/cpfs-release-acquire-files-20261129.E1ccus/main-qa/results.json)保留；TMPDIR为disk4短路径，GOWORK=off，normal CGO0、race CGO1。

| 检查 | 实际 wall 秒 | 退出码 |
| --- | ---: | ---: |
| `go test ./...` | 14.943713 | 0 |
| `go test -race ./fs/cluster/files ./cmd/server` | 57.792872 | 0 |
| `go vet ./...` | 1.112647 | 0 |
| `go build -trimpath -o bin/compactfs .` | 1.226824 | 0 |
| `TestMetaWeightedNetworkIsolationNetNS` 显式启用 | 12.083755 | 0 |

最后一项使用与主树相同SHA的CGO0候选产品启动三Meta/三Data真实进程，验证同宿主netns/veth follower loss、leader多数派丢失、替代者提交及旧状态重开追赶；成功现场保留于 Files artifact 的 `product-gates/`。它是 normal harness/CGO0产品，不能称实际race产品、跨机或掉电证据。受影响包race另行完整通过。

## 保留的失败及限制

1. 首次历史只读预算探针猜错旧work路径，真实退出1；`historical-budget-probe.json`为空，stderr当时仅工具输出、未单独重定向。v2按原report的实际work读取，完整链/marker校验退出0，观察旧case物理leafKV94,718；只作为预算参考，旧证据未改写、未移授资格。
2. 首次candidate准备在 go-list 后、实际build前因工具循环变量遮蔽artifact name，exclusive save拒绝覆盖baseline的 `main.go-build-inputs.json`，真实退出1。原argv、raw go-list、stdout/trace与原因保留在[candidate preparation failure](/srv/compactfs-xfs/disk4/cpfs-release-acquire-screen-20261129.DTazGk/candidate-preparation-failure-v1.json)；该baseline旧名与内容未改。修正变量名后，先验同一原clone/source manifest与ELF尚不存在，使用独立v2输入/日志完成准备build，未改候选、未重跑QA或吞吐case。
3. Files机制夹具最初误将 Quiesce 前已准入borrower期待为拒绝；修正新测试的顺序断言，原已准入owner语义保持。原失败为明确标注的工具stdout transcript，非原始重定向log，见 Files receipt 的 first_failure；早期affected normal/race重叠记录与最终串行QA分别保留。

本步减少的是已完成租约的独立清理命令：新 `Manager.AcquireAfterRelease` 原子编码为既有v1 acquire Remove，Files 有界worker在旧deadline内交接，取消/unknown/Close所有权由专门测试覆盖；无新wire或卷格式。此处是同机、小规模、未清OS cache的固定诊断screen，不能称正式old/current复验、百万级新资格、跨物理机、掉电或HashiCorp生产切换。原正式20.5397倍差距、迁移operator drain/fence与WAL/native conversion、跨机/物理掉电及其余原验收OPEN均保持。

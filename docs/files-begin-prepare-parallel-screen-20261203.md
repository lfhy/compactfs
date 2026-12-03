# Files begin/prepare 并发候选筛选：NOT_ADOPTED

冻结的三对 AB/BA/AB 实测未达原门槛：K8 timed 主指标中位 **−0.93935988%**，仅 1/3 为正；要求为至少 2/3 为正且中位 ≥5%。候选生产与测试均不合入。完整数字见 [JSON](files-begin-prepare-parallel-screen-20261203.json)。

A/B 来源都是精确 `7aa423537316737256edff9379920325e65f02d9` archive；B 仅替换 `fs/cluster/files/direct_begin_prepare_batch.go`，保留每 item 原 Gate、lease、Store.Prepare、Issue、RF3、Sync 与 final Close。它尝试 K≤8 并发，cancel 后 join 全部 worker，再统一清理失败 plans；容量不足保留串行调度。此性能证据不绑定当时 main `f95f093c`。

矩阵在任何产品负载前冻结：6 个 fresh loopback 集群，每个三 Meta weighted voters、三 RF3 Data；每 branch 测 512 文件，scalar/K8 各 warm 64 文件，64 KiB fixed/raw/backend Sync，GOMAXPROCS=2/GOGC=200，CGO_ENABLED=0/GOWORK=off。pair2 为 batch-first，其余 scalar-first。主指标始终为 paired K8 timed files/s(B)/K8 timed files/s(A)−1；scalar control、exec 与 K8/scalar ratio 单列，未替换主指标。

| Pair/order | A K8 timed files/s | B K8 timed files/s | Primary gain | K8 exec gain |
|---|---:|---:|---:|---:|
| 1/AB | 295.401780 | 292.626894 | -0.93935988% | -7.37376389% |
| 2/BA | 295.256706 | 296.877907 | 0.54908189% | 0.80505314% |
| 3/AB | 298.219850 | 290.164351 | -2.70119469% | -4.61107598% |

K8 exec 中位 −4.61107598%；scalar timed control 中位 −0.39795201%。这些是独立诊断数值，不改写拒绝结论，也不能把 whole-file batch 相对 scalar 的收益归因于此方法。

同一私有 SDK ELF 为 A/B 在实际 RPC Call entry 计 attempts，并只在成功写出 client request 帧后计 written；包括 `direct.begin_prepare_batch` 的实际 busy retry。每 stage 最多 admit 8000 Call，超 cap 使矩阵失败；计数/cap 正负控 normal/race 真实 RPC 测试通过。产品 A/B ELF 均不带此 hook。六 case 共 36,215 attempts/成功 request writes，无 cap refusal。

六 case 全部 0 failures，6912 创建文件均完整读回。各 case 每 Data 副本 2304 paths 全集合及 SHA 相同，含 warmup；共 41,472 次 stopped-root SHA 访问。另逐 case 只读审核 21 个已停止 bbolt DB，共 126 库。原 producer report/summary/manifest、worker、日志、DB 与对象全保留在 JSON 的 artifact_root。

预算按用户新授权采用本独立矩阵：6912 创建+6912 全读是 13,824 个逻辑文件事件的硬上界；24 SDK stage 的 admission cap 合计 192,000。逐 case 将 regular files、retained leaf KV、KV 审核读取、Tx.ID 观察、RPC attempts/writes、逻辑事件及 RF3 hash visits 分栏后作刻意重叠求和，均小于 150,000。实际 case sum **846,060** + fixed observation reserve 100,000 = **946,060**（仅原 case 预留模型）。它是实际重叠观察加预留，**不是全部内部历史写入上界 PASS**；retained KV/Tx.ID 无法重建被覆盖或瞬态历史，该上界仍 **UNPROVEN**。旧累计预算阻塞计划原件未修改。

独立终审随后另只读访问 239,268 个 KV、重 hash 41,472 个 RF3 paths；这些不新增产品对象/写操作，但若继续并入相同重叠观察口径，则已观察合计 1,126,800（再加原 reserve 为 1,226,800）。原完整观察预留模型未覆盖终审并已超额（`full_observation_model_exceeded=true`），不能授予完整观察预算资格。946,060 仅指冻结 case 的原观察加预留，不能写成所有后续审计访问的 <1M PASS。后续独立矩阵应在运行前将终审成本纳入。

原 serial-source concurrent-arrival FAIL、candidate Close 夹具错误、zero-arrival FAIL、late-panic arbitration FAIL 均保留 SHA 于 JSON。原 zero-arrival v3 无 stack，其确切原因未独立证明；后续相同症状才直接定位新 fixture 的 old-cut wait。修复及最终 correctness PASS 不授予性能收益。此前隔离候选完整 Files normal/race、全库 normal、vet、pure-Go build 均退出 0。

冻结 PLAN SHA `204d28442509c388a80e98f12ced16cb231226c2f16733fab6adb37316b9c41c`；原 RESULT SHA `0629a1401db6b26b73355909ca2295e715cddb1e66f0a4e3ee0ece2495046801`。无替补轮次、无扩矩阵、无事后改主指标。正式 old/current、当前 HEAD 性能、跨物理机与掉电仍 OPEN；不串联任何后续未实测候选的结果。原件一致性与主指标独审已完成：24 raw workers、126 DB 逐桶、全 RF3 SHA、精确 ns 时间窗与字节/计数均一致，重算同为 NOT_ADOPTED；独审 SHA `9f01d2e1469ff6af4b61eaaa5b46421fe34b26363605e7f981b442001fa35809`。独审不授完整观察预算资格。

本步主树只提交拒绝记录、sanitized JSON、分层指南和地图；Go 源码保持 `f95f093c`。提交前 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...` 与 `go build -trimpath -o bin/compactfs .` 均退出0；full test使用已有缓存，wall分别1.679s、0.513s、1.373s，不作为性能数据。原命令/退出码/log SHA留在 `/srv/compactfs-xfs/disk2/cpfs-bp-screen-main-20261203-kqkf53j5/checks.json`。本地链接、JSON解析、`git diff --check`另行检查。

2026-12-15 Next（`532c6513` 已部署）：本机 local-export owner、storage `/cpfs` 和 GPU `/cpfs` 已切换到同一纯 Go ELF；唯一 post-deploy FIO 为写/读 `95.9/117 MB/s`，写入仍低于约 100 MB/s。不要重复该 FIO、固定副本、RAID/EC 或长矩阵；若继续性能工作，必须先定位新的控制面/持久化等待并完成受影响包验证，再安排一轮诊断。跨物理机、掉电和正式性能资格仍 OPEN。
2026-12-15 Next（direct Data client reuse 已实现）：继续只审计受影响 direct read/RF3 write 的连接和分配边界；不要跑 FIO、固定副本、RAID/EC 或长矩阵。若继续优化，先证明 Data HTTP/control 往返或 raw/compact 调度目标，并保持 exact-Transfer credentials、renew、receipt、Lease/Fencing/CAS/Sync 语义。

2026-12-15 Next（raw-first fallback descriptor reuse 已实现）：继续只审计受影响 Files 写路径和 Data HTTP 请求复用边界；不要跑 FIO、固定副本、RAID/EC 或长矩阵。若有下一步，必须先证明连接/分配目标再改动，并保持 grant、placement hash/length、RF3 和取消/回收语义。

2026-12-15 Next（raw direct-read hash reuse 已实现）：继续只做受影响 Files 读路径边界和压缩/CDC 负控；不要跑 FIO、固定副本、RAID/EC 或长矩阵。若继续优化，优先审计 Data HTTP 请求复用/并发上限，必须保持 descriptor hash、RF3 grant 和失败副本回退校验。

2026-12-15 Next（raw-first multi-window pipeline 已实现）：继续只做窗口流水的边界审计和受影响 Files 测试；不要跑 FIO、固定副本、RAID/EC 或长矩阵。若继续优化，优先从真实远程客户端确认单次大块 `WriteAt` 的窗口并发与 Data HTTP 连接复用，再决定是否还有安全的控制面合并目标；EOF 扩展不得绕过现有顺序 CAS。

2026-12-15 Next（remote direct-read batch 已实现）：继续只做受影响 Files 读路径的边界/回归验证和代码审计；不要跑 FIO、固定副本、RAID/EC 或长矩阵。若后续要追 GPU 网卡利用率，先在真实客户端上用小规模 readback/控制 RPC 计数确认批量路径生效，再单独评估 Data HTTP 并发，不把本机 loopback 结果写成跨机结论。

2026-12-15 Next (raw-first descriptor CPU): duplicate raw hashing is removed from `begin_prepare`; continue only if a measured source target remains, with affected normal/race/vet/build and no broad matrix.

2026-12-15 Next (raw-first direct windows): the client now overlaps only complete aligned fixed windows on raw-first sessions; the server's bounded MaxPlans/lease admission remains the backpressure. Continue this lane only with a measured source-level remote write/placement reduction and focused normal/race/vet/build; do not rerun FIO, fixed-replica, RAID/EC or long matrices without a new target.

2026-12-15 Next (raw-first scanner): keep the deferred periodic scan; if another raw-first optimization is attempted, it must target a measured placement/compute or foreground write boundary and preserve recovery/CAS. Validate only affected normal/race/vet/build; do not repeat FIO, fixed-replica or long matrices without a new source target.

2026-12-15 Next (raw-first): worker accounting is now observable without changing consistency. Do not run broad matrices; if continuing this lane, use the counters in one affected failure/recovery test or implement a source-level placement/compute reduction that removes the measured second RF3 upload while preserving all confirmation edges.

2026-12-15 Next (raw-first): placement-CAS-before-namespace-CAS crash recovery is now covered; do not repeat that or unrelated fixed-replica/long matrices. Continue only with a source-level raw-first or remote-write boundary improvement, affected-package normal/race/vet/build validation, and one later diagnostic if a new measured target justifies it.

2026-12-14 Next (GPU remote write): complete the bounded HTTP body-pool commit and full validation, deploy one clean ELF to the local-export owner and GPU client, then inspect raw-pending/compaction contention. The next code step should prioritize foreground raw writeback over asynchronous compact without allowing raw-cache pressure to deadlock; use one final same-spec GPU fio diagnostic only after the optimization sequence. Do not rerun fixed-replica matrices, touch `/data1`, or claim cross-host/formal qualification.

2026-12-11 Next（group-commit current-HEAD screening negative）：不要重跑 `615aa1fc` 的同两格。写路径下一步审计共享-domain caller 是否可在进入 collector 前绕开会等待完整窗口；若实现，必须证明 disjoint-domain 合并、同-domain 确定性顺序、取消/关闭释放预留、crash-prefix 和同 ELF A/B。只有收益可重复才考虑 opt-in/default；否则 group commit 保持 off。随后按用户优先级推进当前 HEAD direct/session 长时门禁、RAID/EC 有界在线故障和 HashiCorp/started-rollback 外部生命周期；跨机、掉电、100k/1M、24h、正式性能与生产默认仍 OPEN。
2026-12-11 Next（source quorum preflight 已提交）：不要重跑同一 netns/iptables gate。下一步把生产 rollout 的静态 target address/TLS + live source quorum 串成一次真实产品 CLI 命令链，明确静态检查不能证明跨主机可达；之后继续 current-HEAD direct/session 24h、RAID/EC 2–4h 稳态与 HashiCorp 跨机/外部 operator。生产默认仍 weighted；跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能仍 OPEN。见 docs/migration-rollout-source-quorum-preflight-20261211.md。


2026-12-11 Next（transfer typed error 已修）：先完成 focused normal/race、`cmd/server`、整仓 test/vet/pure build 并单独提交。随后按 review 计划做写路径同 ELF group-commit 持久边界小矩阵；不要重复已闭 transfer 四 Meta normal/approval 矩阵。之后当前 HEAD immutable ELF direct/session 3000 轮预热+24h 墙钟门禁，再 RAID/EC 2–4h 有界稳态。生产默认仍 weighted；跨机、物理掉电、K8s/HSM/远程审计与正式性能 OPEN。

2026-12-11 Next（HEAD `fcb0df78` 五条线复审/计划）：先修 `cmd/server/membership.go` transfer 错误分类：服务器返回 typed `cluster.RPCError` 时立即失败且不得调用 `authority.membership.observe`；只有无 typed 响应且调用方 context 未结束的传输中断才进行独立 bounded leader 观察，并补正/负测试。随后用 clean 当前 HEAD 唯一 ELF 做小规模 group-commit off/opt-in 持久边界筛选；再以 immutable ELF + `CPFS_SUPERVISOR_BINARY_SHA256` 做当前 HEAD direct/session 3000 轮预热和 24h 墙钟门禁；RAID/EC 复用真实 loop+dm+ext4 harness 做 2–4h 有界稳态，独立矩阵不超过 1,000,000 操作。生产默认仍 weighted；跨机、物理掉电、K8s/HSM/远程审计和正式性能不得由 loopback/SIGKILL/dm EIO 代替。

2026-12-11 Next（membership transition/transfer 已闭 scoped）：不要重跑同一 normal/approval 矩阵。继续 HashiCorp 生产切换的下一个自洽缺口：只读审计 engine open/snapshot/membership、Meta/Auth 接线与 `/root/compactfs-authority-engine2`，实现真实三节点 Authority 的 open/snapshot/member 证据；随后补离线 migration executor 与 rollback 演练。写路径只继续审计共享 Meta apply、bbolt commit/fdatasync 与 native WAL 聚合，任何优化必须保持确认即持久并做同 ELF A/B。started-rollback 只补外部 operator/跨机/物理掉电/24h；RAID/EC 只评估 2–4h 有界窗口与物理故障；direct/session 只补 24h/跨机。每独立矩阵仍最多 1,000,000 文件对象/操作记录；生产默认仍 weighted。

2026-12-11 Next（RPC persistent reader A/B 已闭 scoped）：不要重跑本八格。下一步按用户五条线推进 HashiCorp 生产切换：只读审计 engine open/snapshot/membership、生产 Meta/Auth 接线和 `/root/compactfs-authority-engine2` 状态，选择一个自洽缺口做真实多进程测试；再补离线 migration executor/rollback 组合。写路径下一步只审计共享 Meta apply、bbolt commit/fdatasync 与 native WAL 的调用聚合，不能重复微优化读缓冲。started-rollback 后续只补外部 operator/跨机/掉电/24h；RAID/EC 只评估 2–4h 有界窗口与物理故障；direct/session 只补 24h/跨机。每独立矩阵仍最多 1,000,000 文件对象/操作记录；生产默认仍 weighted。

2026-12-11 Next（RAID/EC 5m 上限已闭 scoped）：不要重跑本轮 5m 矩阵。下一步转回用户关心的生产切换/写路径：先审计并复验当前 HEAD 的 HashiCorp engine open/snapshot/membership 与离线 migration+started-rollback+reverse 组合；随后针对 profile 的 `readFrame`/JSON 复制做单一有界优化候选，必须保持 wire/HMAC/limit/durability 并附失败与取消测试，再做同 ELF A/B。RAID/EC 只剩 2–4h、物理热插拔/torn write；direct/session 只剩 24h/跨机；这些不得用 dm EIO/loopback 冒充。

2026-12-11 Next（started-rollback target hook 已闭 scoped）：不要重跑同一 helper/systemd/reverse 矩阵。下一步推进用户指定五条线中尚未闭环的 HashiCorp production switch：只读审计 engine open/snapshot/membership 接线和两个 worktree 的 Authority 状态，任何半成品不得 cherry-pick；选取一个自洽缺口实现并做真实多进程测试。随后是 offline migration executor/rollback 组合。写路径仍只接受 crash-prefix + 同 ELF A/B 的持久边界优化；RAID/EC 在既有 30s 内核故障门禁之后评估受 1,000,000 数量上限约束的更长窗口；direct/session 的 24h/跨机仍 OPEN。生产默认仍 weighted；跨机、物理掉电和正式性能不得用 loopback/SIGKILL/dm EIO 冒充。

2026-12-11 Next（RPC fast-path A/B 已闭 scoped）：不要重跑 `364770c0`/`9748bac5` 四格。下一步先用真实外部 process manager 收紧 started-rollback target cancel/wait：当前产品已执行显式 argv 并绑定 executable SHA，但完整生命周期测试仍用无状态 sleep hooks；新门禁必须让 cancel/wait 观察真实 owned target 的退出，覆盖已停止 marker、重复 cancel、wait 失败和 coordinator SIGKILL 恢复，再继续 end-to-end。随后回到 HashiCorp production switch 的 engine open/snapshot/membership 与 offline executor/rollback 组合。写路径下一步只审计共享 Meta apply/bbolt/native 提交聚合；RAID/EC 评估 2–4h 有界窗口，direct/session 评估 24h/跨机。每独立矩阵仍最多 1,000,000 文件对象/操作记录；跨机、掉电和正式性能始终 OPEN。

2026-12-11 Next（capture 夹具抖动已关闭）：不要重跑同一 focused 组。继续完成当前 RPC canonical-frame 快路径的整仓验证；通过后单独提交，随后构建旧/新 ELF 做 mixed c32 交错 A/B。捕获夹具的 3s election 只服务单 owner 协议测试，不替代专用 leader failover 或跨机证据。

2026-12-11 Next（mixed auto all-target profile 已闭合）：不要重跑 `cb022d93` 的单轮 profile。下一步只做 RPC writer/readFrame 与 Authority apply/bbolt 的源码级重复工作审计；若选 RPC frame，需证明 wire 字节、HMAC、大小预检、payload 校验、顺序 ack 和错误/超限路径完全不变，并先做固定 micro 与旧/新 ELF mixed c32 交错 A/B，再考虑实际收益。分块 block 累计、GC 或采样扰动不能单独作为 wall 结论。之后仍按五条线推进 HashiCorp 生产切换、started-rollback 外部 operator、RAID/EC 2–4h/物理故障、direct/session 24h/跨机；跨机、掉电、24h 与正式性能不得由 loopback/SIGKILL/dm EIO 代替。见 docs/writepath-auto-all-target-profile-cb022d93-20261211.md。

2026-12-11 Next（mixed auto profile 接线已提交）：用 clean HEAD 的单 ELF、`--profile mixed --meta-publish-close-coalesce-auto --targets all --cpu-trigger first-mixed-write --runtime-trigger first-mixed-write-finish --pprof-runtime` 做同形 10k d24/f8 三 Meta+三 Data+mount profile。必须 18/18 capture、mount 6/6、0 failure、全量读回与 clean teardown；只在具体共享串行区上改产品代码。

2026-12-11 Next（mixed c32 A/B 已闭合 scoped）：先提交本证据文档与分层地图，不要重跑同四格。下一步在 clean 当前 HEAD 用同形 c32 auto 做 stage-finish 对齐的多进程 profile（三 Meta + 三 Data + mount），只在完整 capture、全量读回和 clean teardown 后判断剩余长尾；默认继续 off。随后按五条线推进：HashiCorp 生产 engine/离线 executor/跨机边界，started-rollback 只补外部 operator/跨机/掉电/24h，RAID/EC 只评估 2–4h 与物理故障，direct/session 只补 24h/跨机。性能矩阵仍每独立矩阵最多 1,000,000 文件对象/操作记录。

2026-12-11 Next（control-leader failover 已闭合 scoped）：先以 clean HEAD 跑受影响包/focused race 后的整仓 test/vet/pure build，并只提交本测试/组合与证据记录；不要重跑同一三轮回合。随后按用户五条线继续：HashiCorp 生产切换只补真实 engine 生产接线/离线迁移 executor 与外部跨机边界；started-rollback 已覆盖 target/control/quarantine/End 及 control leader SIGKILL，后续只补外部 operator、跨机、掉电和 24h；写路径下一步做 direct+FUSE 同 ELF A/B/profile；RAID/EC 只评估 2–4h 有界窗口与物理故障；direct/session 只补 24h/跨机。每独立矩阵仍最多 1,000,000 文件对象/操作记录。

2026-12-11 Next（3000 轮 exact-ELF soak 已 PASS）：下一步在当前无 soak 占用窗口，用 clean HEAD 的单 ELF 跑 direct+FUSE c32 off/auto/auto/off 与 stage-finish 对齐 profile；之后评估启动 24h direct/session soak 和 RAID/EC 更长有界稳态。性能矩阵仍每独立矩阵最多 1,000,000 文件对象/操作记录；跨机、物理掉电、K8s/operator、HSM/KMS、远程审计和正式性能保持 OPEN。

2026-12-11 Next（current-HEAD HashiCorp/started-rollback 已复验）：先只读等待 exact-SHA direct/session soak 到 3000/3000，核对 ELF `e85036ae...`、0 FAIL、进程/端口/temp；随后以 `3679f31d` exact 产品 ELF 做 direct+FUSE c32 同 ELF off/auto/auto/off 与 stage-finish 对齐 profile，只有 crash-prefix、完整读回和同 ELF 收益同时成立才进入默认化评审。started-rollback 下一步补 control-only 集群在 quarantine 与 End 之间的 leader SIGKILL/接替/重启窗口，并继续将 K8s/operator、跨机、物理掉电和 24h 标为外部 OPEN。

2026-12-11 Next（RAID/EC 持续写门禁已通过）：先提交新增 sustained dm-error 测试、记录以及分层地图；exact-SHA direct/session soak 继续只读等待到 3000/3000，并核对 immutable ELF `e85036ae...`、0 FAIL、进程/端口/temp cleanup。随后按五条线计划执行 HashiCorp 三 voter+RF3+leader SIGKILL、六成员 started-rollback→reverse 回归，再做 direct+FUSE c32 同 ELF off/auto/auto/off 与 stage-finish profile，最后评估 direct/session 24h/跨机。跨机、物理掉电、24h、K8s/HSM/远程审计和正式性能不得用 loopback/SIGKILL/dm EIO 冒充。

2026-12-11 Next（五条线执行计划已落盘）：先把计划文档与本轮 quorum preflight 的 operator 契约更新单独提交；然后只读等待 `/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211/soak.log` 到 3000/3000，核对 ELF `e85036ae...`、0 FAIL 和 cleanup。soak 后按 `docs/multiwriter-five-track-execution-plan-9b2b58c4-20261211.md` 顺序：先做 HashiCorp 三 voter+RF3+leader SIGKILL 与六成员 started-rollback→reverse 回归，再做 direct+FUSE c32 同 ELF A/B/profile、RAID/EC 有界持续写 harness，最后评估 direct/session 24h/跨机。跨机、物理掉电、24h、K8s/HSM/远程审计和正式性能不得用 loopback/SIGKILL/dm EIO 冒充。
2026-12-11 Next（quorum preflight 已完成待提交；exact-SHA soak 仍在运行）：先跑整仓 test/vet/build，仅暂存本功能文件并提交 `fix(server): require quorum-confirmed drain preflight`。`/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211/soak.log` 当前约 1432/3000 RUN、1431 PASS、0 FAIL，immutable ELF `e85036ae...`，必须等到 3000/3000 并核对进程/端口/temp cleanup 后才能写 scoped PASS。之后按五条线推进：HashiCorp 生产切换用当前产品 ELF 复验真实三 voter+Data、leader SIGKILL、engine/open/snapshot/membership 与离线迁移+回滚组合；started-rollback 补外部 operator/跨机/掉电缺口；写路径只接受有 profile 归因、crash-prefix 和同 ELF A/B 的候选；RAID/EC 补 online fault 叠加重建期持续写与更长 bounded 窗口；direct/session 等 exact-SHA soak 完成后评估 24h/跨机。跨机、物理掉电、24h、K8s/HSM/远程审计和正式性能仍 OPEN。
2026-12-11 Next（migration rollout target TLS 预检已闭 scoped，exact-SHA soak 仍运行）：先完成 full `cmd/cluster`、整仓 test/vet/build 并单独提交本步；在当前 3000 轮 soak 结束前避免启动会争用 CPU/端口的写路径 suite。不要重跑同一 TLS 矩阵。随后等待 `/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211/soak.log` 达 3000/3000、核对 immutable SHA `e85036ae...`、0 失败和 owned 进程/端口/temp cleanup；未完成不得写成 PASS。之后再做有同 ELF A/B 与 crash-prefix 的写路径协议级融合，并按用户优先级推进 RAID/EC 长窗口、started-rollback 外部 operator 与 direct/session 24h；跨机/掉电/正式性能仍 OPEN。见 docs/migration-rollout-target-tls-20261211.md。
2026-12-11 Next（TLS preflight 已闭 scoped，exact-SHA soak 运行中）：先完成整仓 test/vet/build 并单独提交本步。不要重跑同一 TLS 预检矩阵。等待 `/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211/soak.log` 的 3000 轮 exact-ELF soak 完成，核对 3000/3000、immutable SHA `e85036ae...`、0 轮失败、owned 进程/端口/temp cleanup；不得在中途把日志缺失当 PASS。soak 结束后再决定写路径下一候选（优先有同 ELF A/B 与 crash-prefix 的协议级融合，而不是重复已负向的锁/排队候选）。HashiCorp 跨机、started-rollback 外部 operator、RAID/EC 2–4h/物理、direct/session 24h 与正式性能仍 OPEN。见 docs/hashicorp-production-tls-preflight-20261211.md。
2026-12-11 Next（HashiCorp 生产地址预检已闭 scoped）：先完成整仓 test/vet/build 并单独提交本步。之后不要用预检 PASS 宣称跨机或生产切换；下一步核查真实三节点 Authority 在不同主机上的 engine open/snapshot/membership 与离线 migration executor/rollback 演练。若仍只能在本机执行，应保持 OPEN 并转回可闭合的 started-rollback/RAID-EC/direct-session 生命周界。见 docs/hashicorp-production-preflight-20261211.md。
2026-12-11 Next（mixed publish-close A/B 已完成 scoped）：不要重跑同一 off/auto/auto/off 四格。产品默认继续 false；本结果只支持 mixed direct+FUSE 高并发下的显式 opt-in。下一步回到五条线中可继续实现/真实测试的边界：先复审 HashiCorp 生产切换是否仍有 engine open/snapshot/membership 与离线 executor/rollback 的真实组合缺口；started-rollback 只补外部 operator/跨机/掉电；RAID/EC 只补 2–4h、物理热插拔/torn write；direct/session 只补 24h/跨机。FUSE p50 +1.545% 不得隐藏，跨机/掉电/24h/正式性能仍 OPEN。见 docs/writepath-mixed-publish-close-ab-20261211.md。
2026-12-11 Next（mixed publish-close A/B tooling 已完成）：先按工具测试与整仓门禁提交本步。随后以 clean 单一 runner-built ELF，在 fresh 三 weighted Meta + 三 RF3 Data loopback 集群上顺序跑 mixed d24/f8 10,000×4KiB 的 off/auto/auto/off；每格必须 0 failure、10,000/10,000 full readback、direct 全 `durable_closed`、lane overlap、RF3 path/SHA 关联、mount/进程/端口 clean。分别记录 wall、stage/files/s、direct/FUSE p50/p95/p99；任一 lane 退化则不保留推荐，默认继续 off。此步仍不是跨机、掉电、24h 或正式性能。见 docs/writepath-mixed-publish-close-benchmark-tooling-20261211.md。
2026-12-11 Next write-path step (all-target profile complete): evidence `compactfs-pprof-125ope58` at clean `a22e7d1f` localizes the mixed bottleneck to Meta ordered apply and bbolt persistence, not mount CPU or a single mount lock. Do not rerun that profile. Next extend the mixed benchmark profile with strict static tests so existing adaptive publish-close can be passed to every Meta, then run one clean ELF in off/auto/auto/off on fresh clusters with 10,000/10,000 readback, direct `durable_closed`, lane overlap, RF3 content correlation and clean teardown. Reject regressions in either lane. This remains same-host diagnostic; cross-host, power loss, 24h and formal performance stay OPEN.

2026-12-11 Next write-path step: rerun the completed aligned mixed cell with `--targets all` so all three Meta and all three RF3 Data processes plus the mount are captured. Source commit `69c407f6`/ELF `f35009a4...` already produced 18/18 captures and full readback, but only leader Meta + data-1 + mount. Require the same 0-failure/full-readback/clean-teardown criteria and aligned schedules. Use the all-target evidence with source before selecting one candidate; then update AGENTS/codemap/notes and commit before changes.

2026-12-11 Next write-path step: commit wrapper v6's teardown-safety correction, then clean-build and rerun one bounded mixed d24/f8 profile with `--cpu-trigger first-mixed-write --runtime-trigger first-mixed-write-finish --pprof-runtime --mount-pprof-listen 127.0.0.1:<free-port>` on the exact clean ELF. The prior aligned run `compactfs-pprof-bdt93o76` proved correct 15/15 runtime triggering but only 15/18 captures because child-exit cancellation truncated three Meta-2 downloads. Require 18/18 captures, matching start/finish evidence, full readback and clean teardown. Inspect only workload-aligned mount/RPC/go-fuse/connection profiles before selecting a serialization candidate. Do not change a product lock from readiness samples or one perturbed profile.

2026-12-11 Next（mount pprof 工具已完成，待真实采集）：先提交并 clean-build 本工具，然后使用同一 runner-built ELF 跑 bounded `--profile mixed --mount-pprof-listen 127.0.0.1:<free-port> --pprof-runtime --cpu-trigger first-mixed-write --targets leader`，要求 10,000×4KiB、18/18 captures、mount 6/6、source/binary/report SHA、全量读回与 clean teardown。重点核对 go-fuse request 调度、mount client 的 route/reconnect/write mutex、HTTP connection pool、goroutine 堆积与 block/mutex 栈；不得仅凭 Meta mutex 或 direct 并发猜锁。只有在 mount 与源码共同指向一个具体串行区后，才做一个最小生命周期安全候选，并跑 close/abort/quiesce/retire/evict、真实 SIGKILL crash-prefix 与同 ELF off/on/on/off A/B。跨机、掉电、24h、正式性能仍 OPEN。
2026-12-11 Next（direct-final 排队深度已负向闭合）：不要再实现/重跑“限制 direct final 在 Server.mu 前排队深度”。下一步给真实 FUSE mount 进程增加仅回环诊断并采集 mixed d24/f8 的 goroutine/block/mutex/off-CPU；同时记录 go-fuse 回调并发、mount 远端连接池与队列。只有 mount 证据指向具体串行区后，才做单一候选并带 crash-prefix 与同 ELF A/B。跨机、掉电、24h、正式性能仍 OPEN。
2026-12-11 Next（FUSE 长尾已定量，mount 未采样）：不要重跑 standalone/d1/d8/d24 五格。下一步先给真实 FUSE mount 进程增加仅回环 pprof/goroutine/block/mutex 诊断（或在 runner 中采 mount off-CPU/队列），在 mixed d24 中同时采 Meta/Data/mount；只有 mount 证据确认共享串行区后，才做单一 pin/锁范围候选，并带 close/abort/quiesce/retire/evict 生命周期、真实 SIGKILL crash-prefix 与同 ELF off/on/on/off A/B。publish-close coalescing 默认保持 0；跨机、掉电、24h、正式性能仍 OPEN。
2026-12-11 Next（mixed profile 工具已就绪）：在 clean 当前 HEAD 上用 runner-built 同一 ELF 跑 bounded `--profile mixed --cpu-trigger first-mixed-write --targets all --pprof-runtime`，核对 mixed stage marker、CPU/block/mutex 完整 capture、source/binary/report SHA 和零样本；据此只提出一个有源码证据的安全优化候选，再要求 crash-prefix 与同 ELF 交错 A/B。不得把抽样诊断称性能或优化收益。
2026-12-11 Next（mixed profile trigger 已接线）：使用 clean 同一 ELF 跑 bounded `--profile mixed --cpu-trigger first-mixed-write --pprof-runtime` 前，下一步先把 runtime block/mutex 采样选项透传到 profile wrapper；随后采集 all-target CPU/block/mutex 并核对 stage marker、完整 capture 与 SHA。仍不得把抽样诊断称性能或优化收益。
2026-12-11 Next（mixed c32 已 PASS scoped，长尾待归因）：不要重跑 `104d906d` 的单次 mixed cell。下一步在尽可能相同 host/load 窗口和同一 clean ELF 上分别跑 standalone direct-c32、standalone FUSE-c8 与 mixed（顺序轮换，不能只比较历史 standalone），先用同一 exact latency 口径确认 FUSE p95/p99 变化是否由 mixed 竞争或宿主负载造成；随后对 mixed 开 bounded `--pprof --pprof-runtime`，重点核对 `Server.mu`/`file.mu`、publish-close、Authority acquire/propose、FUSE chunk Write/Sync/Close 的 block/off-CPU 归因。任何产品优化必须保留 RF3/Sync/Lease/Fencing/CAS/`durable_closed`，并另做 crash-prefix 与同 ELF A/B；不得用本单次 121.651 files/s 宣称正式性能或默认收益。

2026-12-11 Next（当前 HEAD 五条线复验已闭 scoped）：不要重跑本轮 8.69s/18.68s/0.83s/8.029s 矩阵。下一步只剩真正未闭合的外部或长时门禁：HashiCorp 生产默认切换与跨机/operator、started-rollback 外部 operator/跨机、RAID/EC 2–4h 物理/热插拔/torn write、direct/session 24h、写路径 direct+FUSE 混合 c32/长尾。任何新默认必须绑定 crash-prefix、全量校验和同 ELF A/B。

2026-12-11 Next（soak ELF SHA 已接）：下一次 direct/session 长 soak 必须用 runner-built ELF、设置 `CPFS_SUPERVISOR_BINARY_SHA256` 并保留 `-v` 起始日志；不要重跑当前已闭的 3000 轮短门禁。继续按五条线复审顺序推进 HashiCorp 三 voter/leader SIGKILL、六成员 started-rollback、RAID/EC dm EIO 与 direct+FUSE 混合 c32。跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能始终 OPEN。

2026-12-11 Next（五条线复审 @ `466d05fd`）：先复验本 HEAD 的 HashiCorp 三 voter supervisor+leader SIGKILL 与六成员 started-rollback 单一链，不重跑已闭矩阵；同时复跑 RAID/EC 真实 dm EIO 叠加重建写。随后给 direct/session 长 soak fixture 增加启动 ELF SHA 记录与缺失 fail-fast，再考虑 direct+FUSE 混合 c32/长尾。生产默认仍 weighted；跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能始终 OPEN。见 docs/multiwriter-five-track-review-466d05fd-20261211.md。

2026-12-11 Next（auto K=8 crash-prefix 已闭 scoped）：不要重跑本矩阵。下一步用至少 direct+FUSE 混合 client 复验 c32/长尾，并继续推进 HashiCorp 生产切换、四成员 started-rollback 真实生命周期、RAID/EC 在线收敛与 direct/session 生产 supervisor 组合。默认 auto/window 均保持关闭，直到跨 Client/FUSE、跨机、物理掉电、24h 与正式性能边界明确；同宿主 SIGKILL 不得冒充这些外部资格。见 docs/writepath-publish-close-auto-k8-crash-prefix-20261211.md。

2026-12-11 Next（publish-close auto A/B closed scoped）：不要再重跑本四轮 off/auto/auto/off 矩阵。下一步只补 auto 模式的 K=8 crash-prefix，并分别在非 fused/fused native tail 的四条 crash cut 上冷重开；之后用至少 direct+FUSE 混合 client 复验 c32/长尾。默认保持 false，直到这些与跨机/掉电/24h/正式性能边界处理清楚。随后优先 HashiCorp 生产切换、四成员 started-rollback 真实生命周期、RAID/EC 在线收敛、direct/session 生产 supervisor 组合。
2026-12-11 Next（writepath report metadata 已修）：新生成的 writepath report 会按 validated plan 写出实际 population 和 writer 列表；历史四份 `b2e5b1f6` A/B report 的旧 `not_run` 文案仍硬编码 c1/c8，引用时必须按 `.stages` 的真实 c=1/8/32 指标，不能把旧文案当矩阵声明。下一步用这些原始指标写 A/B 证据，再复查 K=8 auto crash-prefix；之后回到 HashiCorp 生产切换。

2026-12-11 Next（publish-close adaptive auto 已实现待证）：先跑 focused race 与完整 files/cmd/server；再用同一产品 ELF 交错跑 10k c1/c8 的 off/auto，至少加 32-writer，核对 success/failure、durable_closed、full readback、RF3 content check、p50/p95/p99，并重跑 K=8 coalesced SIGKILL crash-prefix。c1 必须接近原 off，c8 应接近显式 5ms 收益；否则默认继续 false 并记录负收益。不得把 WAL/volume/Sync/RF3/Lease 边界变化混入该调度优化。之后回到 HashiCorp production cutover 与 started-rollback external operator 缺口。

2026-12-11 Next（supervisor systemd Restart=on-failure 已闭 scoped）：不要重跑该 systemd 单 Meta 门禁。systemd 作为外部 service manager 已证明能重启被 SIGKILL 的 supervisor 并得到新 child/同身份 serving；K8s/operator 仍是外部边界。下一小步转到 HashiCorp 生产切换剩余的 offline rollout/rollback fail-closed、engine membership/snapshot 组合与真实 operator 语义；started-rollback 只补真实外部 operator、跨机与掉电。见 docs/hashicorp-supervisor-systemd-restart-20261211.md。

2026-12-11 Next（三 voter Meta supervision 已闭 scoped）：不要重跑该矩阵。下一小步转到 HashiCorp 生产切换的外部 operator/service-manager 生命周期、engine membership/snapshot 接线和 offline rollout/rollback fail-closed；started-rollback 只补真实外部 operator、跨机与掉电。进程监督已证明三 voter 各自 owned child 的 leader SIGKILL→survivor election→same-identity follower rejoin→confirmed write→clean stop，但仍不替代 systemd/K8s/operator、跨机、物理掉电、24h 或正式性能。见 docs/hashicorp-three-voter-supervisor-20261211.md。

2026-12-11 Next（HashiCorp Meta process supervisor 已闭 scoped）：不要重做单 Meta restart-on-exit 的单元/真实门禁。下一小步把三 voter Meta 全部放在生产 `supervise-hashicorp` 下，真实 SIGKILL 当前 leader 的 owned child，验证 survivor 选主、原 child 同身份重启为 follower、写入/读回和旧 supervisor 停止清理；仍属同宿主 scoped，不替代 systemd/K8s/operator、跨机、物理掉电或生产默认。随后回到 offline rollout/rollback fail-closed 与写路径。见 docs/hashicorp-meta-supervisor-20261211.md。

2026-12-11 Next（RAID/EC dm EIO 叠加重建期写已闭）：不要重跑该矩阵。下一步优先 HashiCorp 生产切换的外部 operator/supervisor、engine membership/snapshot 与 offline rollout/rollback fail-closed 缺口；started-rollback 只补真实 operator/跨机/掉电。RAID/EC 只剩物理介质、torn write、cache 掉电等外部边界。见 docs/array-rebuild-dm-eio-concurrent-writes-20261211.md。
2026-12-11 Next（9b90eb14 写路径四窗 A/B 已闭）：不要重跑同一矩阵。继续 RAID/EC 当前 HEAD 的在线 kernel fault 叠加重建期写组合，随后只补 HashiCorp 生产切换的真实 executor/membership/rollback 与 fail-closed 缺口；started-rollback 只补外部 operator、跨机、掉电。写路径非零窗口仍不默认化，正式性能/跨机/掉电/24h OPEN。见 docs/writepath-current-head-9b90eb14-ab-20261211.md。
2026-12-11 Next（direct/session 3000 轮已 PASS，写路径 A/B 重跑中）：不要重启 3000 轮 soak。首次 systemd A/B runner 在开窗因 PATH 缺 `/usr/local/go/bin` 且 `go` 不存在而 0s 失败，失败日志保留；已用固定 PATH 的独立 runner 重新托管 `compactfs-writepath-ab-current-9b90eb14`，四窗顺序 0/5000/5000/0 us。完成后必须核对同 ELF SHA、四窗 success/0 failures/10k durable_closed/full readback/RF3 spot check、p50/p95/p99/wall/fallback，再决定默认；任何负收益保持默认0并记录。之后推进 RAID/EC 在线故障叠加重建写入与 HashiCorp 剩余 fail-closed/operator 缺口；跨机、掉电、24h 与正式性能仍 OPEN。
2026-12-11 Next（当前 HEAD started-rollback→reverse→weighted 已闭 scoped）：不要重做 `9b90eb14` 的单一真实链。下一步按用户关注顺序推进：等待 direct/session 3000 轮与写路径四窗 A/B 完成并如实归档，随后用当前 HEAD 跑 RAID/EC 在线故障叠加重建期写、检查 HashiCorp 生产切换剩余 fail-closed/operator 缺口；started-rollback 只补外部 operator、跨物理机与掉电，不用同宿主复跑替代。生产默认仍 weighted；任何负收益继续回退并保留默认 0/原路径。
2026-12-11 Next（started-rollback control retirement fallback 已闭 scoped）：不要重做 Files 退休窗口 control 路由修复或六成员主链。下一步按用户点名顺序推进：HashiCorp production cutover 的 engine open/snapshot/membership 与 offline migration executor/rollback 真实组合；started-rollback 只补外部 operator/更强成员/跨机缺口；随后写路径继续同一持久边界的小步协议融合并带 crash-prefix + 同 ELF A/B；RAID/EC 做在线介质故障叠加重建期持续写；direct/session 等当前 3000 轮 bounded soak 完成后按结果收敛。不得把同宿主 loopback/SIGKILL 当跨机或掉电。生产默认仍 weighted；跨机、物理掉电、K8s/HSM/远程审计、24h 与正式性能始终 OPEN。见 docs/started-rollback-control-retirement-fallback-20261211.md。
2026-12-11 Next（coalesced scalar final crash-prefix 已闭 scoped）：不要重做四边界 SIGKILL 主矩阵。下一步回到用户点名顺序：HashiCorp production cutover 的 offline executor/engine membership/rollback 真实组合，started-rollback 已有真实生命周期只补缺口，再推进 RAID/EC 在线故障叠加重建期写与 direct/session 有界 churn。写路径只在至少保留现有持久边界的协议级融合/批量上继续，并附带 crash-prefix 与同 ELF A/B；默认窗口继续0。跨Client/FUSE、32+ writer、跨机、物理掉电、torn-write、24h和正式性能保持 OPEN。见 docs/writepath-publish-close-coalesced-crash-prefix-20261211.md。
2026-12-11 Next（adaptive peer wait A/B 已记录）：下一步补 coalesced scalar final 的 native SIGKILL crash-prefix（before-native/after-native-sync/after-proof/after-durable-closed）与冷重放，再决定是否允许显式高并发推荐值；默认仍0。随后回到 HashiCorp production cutover 的 offline executor/engine membership、started-rollback 单一真实组合、RAID/EC online fault 叠加重建写与 direct/session 有界 churn。跨Client/FUSE、32+、跨机、掉电、24h和正式性能保持 OPEN。见 docs/writepath-publish-close-adaptive-peer-wait-20261211.md。
2026-12-11 Next（publish-close A/B 已记录，默认仍0）：下一步做同一持久边界的 SIGKILL crash-prefix + 交错重复，再决定是否提供高并发显式推荐值；不要按5ms默认化，c1已实测显著退化。随后优先转 HashiCorp 生产切换的 engine open/snapshot/membership 与 offline migration executor/rollback、started-rollback 单一真实组合，再做 RAID/EC 在线故障叠加重建写与 direct/session 有界 churn。跨机、物理掉电、K8s/operator、HSM/远程审计、24h和正式性能始终 OPEN。见 docs/writepath-publish-close-coalesce-ab-20261211.md。
2026-12-10 Next（服务端 publish-close 合并代码已闭 scoped）：先用 clean 单一产品 ELF 做 writepath 同宿主 off/on（默认窗口0 vs 非0）配对，所有 cell 必须 10k/10k `durable_closed`、0 failures、全量读回并记录 RF3 校验状态；负收益则保持默认0并记录回退，不把 loopback 当正式性能。随后继续用户优先项：HashiCorp 生产切换的 engine open/snapshot/成员与 offline migration executor/rollback、started-rollback 真实组合、RAID/EC 在线介质故障叠加重建写、direct/session 有界 churn。跨机、物理掉电、K8s/operator、HSM/远程审计、24h 与正式性能始终 OPEN。见 docs/writepath-server-publish-close-coalesce-20261210.md。
2026-12-10 Next（HashiCorp target runtime v12 门禁已闭 scoped）：不要重做 runtime config identity / v11→v12 兼容 / 四六成员 started-rollback 主路径。下一步继续用户优先项：把 HashiCorp 生产切换的 engine open/snapshot/membership 与 offline migration executor 收敛为单一真实组合，同时保持 weighted 默认和不完整配置 fail-closed；随后写路径基于现有 block/off-CPU profile 做同一持久边界 crash-prefix + 同 ELF A/B，RAID/EC 补在线介质故障叠加重建期写，direct/session 做有界 churn/长门禁。跨机、物理掉电、K8s/operator、HSM/远程审计、24h 与正式性能始终 OPEN。见 docs/hashicorp-target-runtime-preflight-20261210.md。
2026-12-10 Next（rollout preflight 已闭 scoped）：不要重做只读 preflight 或逐阶段真实产品调用。下一步优先收敛 HashiCorp production cutover 的 operator 可执行缺口：把 stopped weighted source、destination roots、target bootstrap/serving 的前置条件、失败 resume 与回退顺序组织成可恢复的离线 executor，并证明不完整 HashiCorp 配置与生产默认 weighted 均 fail closed；随后复验 started-rollback 单一组合。并行优先级保持：写路径同一持久边界 crash-prefix+同 ELF A/B、RAID/EC 在线故障叠加重建写入、direct/session 有界 churn。生产默认仍 weighted；跨机、物理掉电、外部 operator、24h、K8s/HSM/远程审计与正式性能始终 OPEN。见 docs/migration-rollout-preflight-20261210.md。
2026-12-10 Next（真实三成员 stopped weighted 根 set 生命周期已闭 scoped）：不要重做同根 per-member+set prepare/adopt/rollback/repeat 或 weighted restart 读回。下一步进入 HashiCorp production cutover 的 operator 可执行边界：收敛 stopped weighted source → destination roots → target bootstrap/serving 的前置条件、失败 resume 与 rollback 顺序，并用真实产品进程验证默认 weighted 与不完整 HashiCorp 配置 fail closed；随后复验 started-rollback 组合，再按 profile 推动写路径同一持久边界 crash-prefix+同 ELF A/B、RAID/EC 在线故障叠加重建写、direct/session 有界 churn。生产默认仍 weighted；跨机、物理掉电、外部 operator、24h、K8s/HSM/远程审计与正式性能始终 OPEN。见 docs/weighted-migration-set-lifecycle-20261210.md。
2026-12-10 Next（multi-member migration set 已闭 scoped）：不要重做 set prepare/rollback 或 SIGKILL 主路径。下一步把 set 编排接到真实三成员停止的加权 Meta 根上，验证 per-member destination/quarantine receipt 与完整 stop→prepare→rollback→weighted restart 读回；随后推进 HashiCorp production cutover 的 offline executor、started-rollback operator 组合与 fail-closed 默认边界。再之后是写路径同一持久边界 crash-prefix + 同 ELF A/B、RAID/EC 在线故障叠加重建期写、direct/session 有界 churn。集合不是跨目录事务；生产默认仍 weighted，跨机、物理掉电、外部 operator、24h、K8s/HSM/远程审计与正式性能始终 OPEN。见 docs/authority-migration-set-orchestration-20261210.md。
2026-12-10 Next（interrupted staging 显式恢复已闭 scoped）：不要重做 blind-retry/显式 archive 路径。下一步继续用户点名的 HashiCorp production cutover 单一真实组合（migration→HashiCorp serving→started-rollback→weighted readback）及多成员 prepare/rollback 中断；随后写路径 crash-prefix+同 ELF A/B、RAID/EC 在线故障叠加重建期写、direct/session 有界 churn。自动删除 staging 不应实现为默认行为。生产默认仍 weighted；跨机、物理掉电、外部 operator、24h、K8s/HSM/远程审计与正式性能始终 OPEN。见 docs/migration-authority-prepare-interrupt-20261210.md。
2026-12-10 Next（真实 old/current mixed-version 已闭 scoped）：不要重做 pre-capability voter 拒绝或 End replay history；下一步转 HashiCorp production cutover 的离线迁移 executor/回滚真实演练与生产默认切换边界，仍保持 weighted 默认直到完整验收。随后回到用户点名的写路径 crash-prefix+同 ELF A/B、RAID/EC 在线故障叠加重建期写、direct/session 剩余门禁。跨机、物理掉电、外部 operator、24h、K8s/HSM/远程审计与正式性能始终 OPEN；同宿主 loopback/SIGKILL 不得替代。见 docs/authority-hashicorp-mixed-version-lifecycle-20261210.md。
2026-12-10 Next（End replay history 已修）：下一步跑真实 old/current 产品 ELF 三 Meta+三 RF3 Data mixed-version 生命周期，必须覆盖旧 voter capability 拒绝、升级/降级恢复、leader SIGKILL、exact End 与重启重放；若 End 前仍有未重启的 voter，应补齐生命周期而不是放宽生产 all-voter 门禁。之后继续 HashiCorp production cutover 的离线迁移 executor/回滚，以及写路径 crash-prefix+同 ELF A/B、RAID/EC 在线故障、direct/session 门禁。跨机、物理掉电、24h、外部 operator 与正式性能仍 OPEN。见 docs/authority-serving-drain-end-replay-history-20261210.md。
2026-12-10 Next（started-rollback 夹具已闭 scoped）：不要重做六成员冷重启 quiescent-cut 或 End-applied-before-fence-clear 门禁。focused race 已 `-count=3` 全 PASS；下一步直接回到用户优先级：先收敛/补强 HashiCorp production cutover 的可执行 fail-closed 边界，再推进写路径同一持久边界的 crash-prefix + 同 ELF 性能 A/B、RAID/EC 在线故障叠加重建期写、direct/session 有界 churn。生产默认仍 weighted；不得用同宿主 loopback 代替跨机、物理掉电、24h、外部 operator 或正式性能。见 docs/started-rollback-quiescent-cuts-20261210.md。
2026-12-10 Next（operator snapshot 顺序已闭 scoped）：不要重做六成员 prepare 前 snapshot 主路径。新顺序 `-count=10` 全 PASS；下一步先修本次 focused race 暴露的两个独立夹具时序问题：1）六进程冷重启后在停进程/开 native 前必须取得 quiescent cut，避免 native marker 已推进而 status DomainApplied 仍旧；2）End 后重启 full-Meta 时必须先等待其 applied cut 覆盖 End 并确认 operation hold 消失，再执行 fence clear。修后六成员 `-race` 至少 `-count=3`，失败原样保留。之后继续 HashiCorp production cutover 的 offline migration executor/rollback、写路径同一持久边界 crash-prefix+同 ELF A/B、RAID/EC 在线故障叠加重建写、direct/session 有界 churn。跨机、物理掉电、24h、外部 operator 与正式性能仍 OPEN。见 docs/started-rollback-operator-snapshot-order-20261210.md。
2026-12-10 Next（raftstore 闭区间缺陷已修）：先完成全仓门禁并独立提交；随后诊断修复后六成员运行在 AddVoter、InstallSnapshot restart、六进程冷重启全部成功后出现的 operator snapshot transport EOF，不得把已完成的六成员冷启动当成 started-rollback PASS。修通后再跑六成员 `-count=3`。见 docs/raftstore-inclusive-delete-range-20261210.md。
2026-12-10 Next（HashiCorp bootstrap preflight 已闭 scoped）：不要重做 `join_existing`/plan/bootstrap 的早期拒绝路径；下一步推进真实双产品 ELF rolling upgrade/downgrade、started-rollback 当前 lifecycle 的 operator 组合，以及 direct/session 有界长 soak 归档。写路径只做同一持久边界且带 crash-prefix 与同 ELF A/B 的候选；RAID/EC 在线介质故障要叠加重建期写。生产默认仍 weighted；跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能仍 OPEN。见 docs/authority-hashicorp-bootstrap-preflight-20261210.md。
2026-12-10 Next（五成员 started-rollback 当前 HEAD 已复验 scoped）：当前 ELF `e0506591...` 的 `-count=1` PASS 11.69s、同 ELF `-count=3` PASS 10.54/10.75/11.04s；早先 immediate snapshot EOF 作为未闭合夹具观察保留。下一步不要重跑四/五成员主路径，优先实现 mixed-version 安全门禁：serving-drain v2 begin/active-End 必须在 leader 提案前要求每个 voter 广告独立 capability，旧 voter 缺失时确定拒绝且不写记录；随后做真实产品进程负向测试、HashiCorp 生产切换 fail-closed 配置和组合门禁。写路径只接受协议级融合/批量并带 crash-prefix 与同 ELF A/B；RAID/EC 做在线故障叠加重建期写；direct/session 做有界 churn。跨机、物理掉电、24h、生产默认与正式性能仍 OPEN。见 docs/started-rollback-five-member-revalidation-361cf611-20261210.md。
2026-12-10 Next（migration-hold follower drain 已闭 scoped）：不要重做 exact-hold follower begin/end 主路径。下一步按用户优先项推进 HashiCorp 生产切换剩余边界（真实 `>3` under-hold 成员编排、production default/started-rollback 组合与混合版本升级门禁），随后做 started-rollback 当前 HEAD 复验、写路径单一持久边界 crash-prefix + 同 ELF A/B、RAID/EC 最大可行在线故障叠加重建写，以及 direct/session 有界 churn。mixed-version、跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能仍 OPEN。见 docs/authority-serving-drain-under-migration-follower-20261210.md。
2026-12-10 Next（HashiCorp root-set resume 已闭 scoped）：不要重复 128 成员 SIGKILL 主路径；下一步继续 HashiCorp production switch 的剩余生产边界，优先把 root-set/seed/prestart/serving 的 operator 前置条件与 failed-resume/rollback 顺序收敛为显式可执行流程。写路径下一步仍按 profile 只做一个保留 Sync/RF3/Lease/Fencing/CAS 的持久边界 A/B；RAID/EC 做最大可行的在线故障叠加重建写窗口；direct/session 做有界 churn。跨机、物理掉电、24h、K8s/HSM/远程审计、生产默认与正式性能仍 OPEN。
2026-12-10 DIAGNOSTIC（clean HEAD 写路径 profile）：在 `628daf77` 同一产品 ELF `73cc8027...` 上重采 10k×4KiB c8 CPU/block/mutex：stage 78.594s、p50 48,652us、p95 76,719us、p99 91,686us、0 失败、10,000/10,000 durable_closed、全量读回。Meta focus 显示 create/prepare 94.49s cumulative，其中 create 50.86s、begin/prepare 43.63s；create handler 发布后等待 `s.mu` 安装 handle 29.53s。源码同时显示 `tryLegacyDirect` 与 final batch 在 publication/mapping/fresh-Sync/Close 期间持有 `s.mu`，而不同 inode 因此可能被进程内全局锁串行化。Data CPU 仅 4.01s/20s，inventory submit block 1.15s、payload 约 92ms；不能单独推断 Data 是 wall 上限。该 profile 只支持下一步“短锁最终发布 + 完整 final revalidation”候选，尚未证明收益；不改变 Sync/RF3/Lease/Fencing/CAS/卷格式，也不是跨机、掉电、24h 或正式性能证据。见 docs/writepath-profile-628daf77-20261210.md。
2026-12-10 Next（真实五成员 started-rollback 已闭 scoped）：不要重复四/五成员主路径；>5 成员的泛化能力只到有序 plan-added set，尚未定义/验证无界成员数。下一步回到用户优先项：HashiCorp production switch 的剩余 fail-closed 配置、drain/rollback 与离线迁移 executor 组合；写路径基于当前 HEAD 的 block/off-CPU profile 做同一持久边界 A/B；RAID/EC 继续补真实在线介质故障叠加重建期写；direct/session 补剩余全局门禁与有界 churn。生产默认仍 weighted；跨机、物理掉电、24h、K8s/operator、HSM/远程审计与正式性能仍 OPEN。见 docs/migrated-started-rollback-five-member-20261210.md。
2026-12-10 Next（100k RAID/EC 重建期覆写已归档）：下一步进入用户优先项中的 started-rollback 真实 5+ 成员生命周期，先复用现有四成员真实链和 >4 plan projection，但必须新增真实进程成员、逐成员 stop/proof/control copy 和 post-close 读回，不能用 unit projection 冒充。随后做写路径同一持久边界的 profile/A-B、RAID/EC 在线故障叠加重建期写、direct/session 有界长 soak。100k 矩阵请求 1h 但实际仅数分钟，1h/2–4h、物理故障、跨机、掉电、24h 与正式性能仍 OPEN。

2026-12-10 Next（follower pre-serving drain 已闭 scoped）：下一步先把已完成的 RAID10/EC 各 100k seed、275,146/177,493 write ops、rebuild covered、Failed=0、100k 读回矩阵归档为独立提交，明确实际 write stage 约 4m35s/5m20s，不能外推 1h 或 2–4h。随后推进 started-rollback 真实 5+ 成员生命周期、写路径同一持久边界的 profile/A-B、RAID/EC 在线故障加重建期写、direct/session 有界长 soak。migration-hold follower drain、mixed-version rolling upgrade、跨机、物理掉电、24h、生产默认与正式性能仍 OPEN。

2026-12-10 Next（started-rollback 在当前 HEAD 复验通过）：四成员真实链在 `6c96899d` 仍 PASS 10.74s；下一步不再重复四成员，真实 5+ 成员进程门禁与 >4 离线投影分开记录。direct/session 3000 轮 soak 收敛后归档，再做 direct/session 有界 churn、RAID/EC 最大可行 duration 矩阵（1M 操作上限内）与写路径 block/off-CPU 后的单一边界 A/B。跨机、物理掉电、24h、生产默认与正式性能仍 OPEN。

2026-12-10 Next（>4 离线投影已闭，真实进程仍 OPEN）：先不重启 direct/session 3000 轮 soak；其收敛后再决定是否把 5+ 成员真实 Meta 进程 started-rollback 作为独立门禁，不要用六成员 unit test 冒充真实生命周期。随后按用户顺序做 direct/session 归档、RAID/EC 最大可行 duration 矩阵（注意 1M 操作上限与重建窗口实际长度）、写路径 block/off-CPU 后的单一持久边界 A/B、HashiCorp 生产默认外部阻塞记录。跨机/掉电/24h/正式性能仍 OPEN。

2026-12-10 Next（RAID/EC duration/overwrite harness 已就绪）：先等正在运行的 direct/session 3000 轮 soak 收敛，不重启；随后在 disk2/disk4 隔离根启动真实 2–4h RAID/EC duration/overwrite 矩阵。使用固定 seed key 覆写与 WRITE_INTERVAL，确保 seed+Put 尝试不超过 1,000,000；日志必须 record_operations_rebuild_covered=true 且 complete/Failed=0、全量读回，否则记录失败，不得外推长稳态。生产默认、物理故障、跨机、掉电、24h 与正式性能仍 OPEN。见 docs/array-rebuild-sustained-duration-20261210.md。

2026-12-10 Next（drain operator 门禁已闭 scoped）：`server drain begin --expect-node` 防静默改道、`server drain preflight` 只读 go/no-go 已提交并由真实 weighted/HashiCorp 三进程生命周期回归（4.289s/6.085s）。下一步：started-rollback >4 成员组合、follower serving drain（仍未实现）、RAID/EC 有界 2–4h 重建期持续写（需给 harness 增加 duration/overwrite 模式，现有 100k 对象上限只能覆盖约 8–13 分钟）、direct/session 2–4h churn；跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能仍 OPEN。
2026-12-10 Next（clean 交错 A/B 已闭）：同一 ELF `d1e888dd...` 三轮交错 off/on 证明 c8 +39.6%、c4 +17.2%，c1/c2 在噪声内；coalescing 继续 opt-in 默认关闭。下一步按用户点名顺序：HashiCorp/started-rollback 生产 operator 前置检查与 drain 完整生命周期（follower serving drain 仍未实现，已有 `--expect-node` 防静默改道）、>4 成员组合、RAID/EC 有界长稳态重建写入、direct/session 2–4h churn；跨机、物理掉电、24h 与正式性能仍 OPEN。
2026-12-10 Next（pair→scalar 候选已测）：dirty 最终同一 ELF `529b117b...` 的 10k×4KiB 产品 A/B 已使 c2 从上一版 +9.33% 回到 +0.86%，同时保留 c4 −14.80%、c8 −26.34%；先提交该客户端调度和前序 singleton 改动，再 clean HEAD 复验与交错重复。随后按用户点名顺序推进 HashiCorp 生产切换（跨机/HA operator drain、默认切换/回滚演练）、started-rollback 生产组合、RAID/EC 2–4h 重建期持续写、direct/session 有界 churn。不能把本轮同宿主顺序 fresh-cluster 当作正式性能；跨机、物理掉电、24h 与正式性能仍 OPEN。

2026-12-10 Next（HEAD `5ecd2230`，五条线复审）：P0 follower serving drain：target 在本地 Quiesce callback 内采样 owner proof + Authority status，barrier 保持，经 Meta 身份发给稳定 leader；leader 只对 exact cluster/incarnation/epoch active-ready follower 提交按 NodeID 分键的 drain；target 在释放 barrier 前确认 applied，重启后 exact End 前拒绝 serving。P1 收敛已在跑的 direct/session 3000 轮（不得重启）。P2 RAID/EC 增加受 1,000,000 操作上限的 bounded duration/overwrite，真实 disk2/disk4 跑。P3 >4 成员 started-rollback 投影。P4 单一 crash-prefix 写路径协议 A/B。生产默认、跨机、掉电、24h、K8s/HSM/远程审计与正式性能仍 OPEN。

2026-12-10 Next（coalescer singleton fast path 已 clean 复验）：clean `af7999c4` 10k on/off c1 130.323/129.216s、c2 99.667/91.159s、c4 74.084/82.145s、c8 58.870/78.592s；c1 已回到 off 噪声范围，c4/c8 快约 9.8%/25.1%，c2 仍慢约 9.3%。下一步要么证明 batch-of-two 的固有成本并保持默认关闭，要么做服务端两调用路径，不能靠加大窗口；再做交错重复以量化宿主漂移。任何改动保留 Sync/RF3/Lease/Fencing/CAS、未知 ACK 和 `durable_closed`。随后继续用户点名的 HashiCorp 生产切换/started-rollback 生产 operator、RAID/EC 2–4h 重建期持续写、direct/session 有界 2–4h churn；跨机、物理掉电、24h 与正式性能仍 OPEN。

2026-12-10 Next（存活 leader 自移除已闭 scoped）：HashiCorp 生产切换仍需真实 cross-host/HA 外部 supervisor 的 stop/start/drain、生产默认切换与回滚演练；本机 loopback 四进程不能替代。started-rollback 已闭同一真实链到 reverse→weighted，剩余外部 systemd/K8s operator 与 >4 成员编排。写路径下一步按已采 profile 做单一保留 Sync/RF3/Lease/Fencing/CAS 的边界改动，带 SIGKILL crash-prefix 与同 ELF 10k c8 A/B；RAID/EC 只剩物理热插拔/撕裂写/缓存掉电/2–4h；direct/session 等 500 轮有界 soak 结果后再做 2–4h churn，不能宣称 24h。
2026-12-10 Next（五条线复审后，HEAD `477a2c2b`）：P0 先修 direct/session soak fixture：非 ephemeral 端口范围、关闭 MPTCP、按测试释放 claim、健康探测禁用 keep-alive，保留原 3h FAIL 并跑有界复验。P1 做分区下存活 HashiCorp leader 自移除/plan successor/survivor 重选。P2 跑 10k c8 单 Client coalescing off/on 配对，只有真实收益且 crash-prefix 完整才改写路径。P3 RAID/EC 有界长稳态与重建期第二故障。P4 更新生产 operator 契约与外部阻塞。生产默认仍 weighted；跨机、掉电、24h、K8s/HSM/远程审计与正式性能 OPEN。

2026-12-10 Next（P4 分区期成员变更已闭 scoped）：真实四 netns/iptables 下 AddVoter（单 follower 分区）、恢复 catch-up、隔离移除 voter 的 RemoveServer、removed 进程不可隐式 re-add 均已通过（`-count=5` ×2、race ×2）。剩余生产切换项：分区期间**存活 leader** 发起 RemoveServer（本测试要求删除目标不是 leader）、长/部分分区、跨机 catch-up、K8s/operator drain、HSM/远程审计与 24h/正式性能。下一步按用户点名顺序推进写路径性能：现有 profile 指向每文件 4 次 Authority/Raft 持久边界与 legacy direct 串行；只做一个保留 Sync/RF3/Lease/Fencing/CAS 的协议级改动，必须带 SIGKILL crash-prefix 与同 ELF 10k c8 A/B，负收益回退。之后 direct/session 有界 2–4h churn 独立轮次。生产默认仍 weighted；跨机、物理掉电与正式性能仍 OPEN。

2026-12-10 Next（P2 dm-flakey 已闭 scoped）：raid10/ec(k4,m2) 重建期真实内核间歇 EIO 已证明 fail-closed + cursor/resume + 写读回 + record 一致性（`-count=3` 8.683s、race 4.267s）。RAID/EC 剩余只余物理热插拔、短写/撕裂写、控制器缓存掉电、2–4h 持续写、跨机、24h 与正式性能，均为外部或长时门禁。下一步按用户点名顺序优先 HashiCorp 生产切换剩余项（真实分区期间成员变更、生产 supervisor/operator drain、跨机/掉电/24h 仍 OPEN）与写路径 profile 后的单一边界改动（必须 crash-prefix + 同 ELF A/B，禁止减 Sync/RF3/Lease/CAS），并保留 direct/session 有界重连抖动独立评估。

2026-12-10 Next（R4 已闭 scoped）：单一真实产品生命周期 migration→HashiCorp serving→started-rollback→reverse→weighted native replay/serving 已由 `COMPACTFS_META_STARTED_ROLLBACK_REVERSE=1` 串通并通过 `-count=2`（30.504s），cut45→native45、新写 applied59、leader SIGKILL 后重读。下一步按用户点名下一条推进写路径性能：先采生产 10k c8 block/off-CPU 与阶段等待，任何改动保留 Sync/RF3/Lease/Fencing/CAS 并带 crash-prefix 与同 ELF A/B；随后 RAID/EC 重建期热替换/介质抖动、direct/session 有界 2–4h churn、分区期成员变更。生产默认仍 weighted；跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能仍 OPEN。

2026-12-10 Next（R4）：把 migration→HashiCorp serving→started-rollback→reverse→weighted native replay/serving 串成单一真实产品生命周期，并在链内复用 cut 57 读回与两次 leader SIGKILL；之后处理 P1 写路径 profile/批量 release、P2 重建期介质抖动、P3 2–4h churn、P4 分区期成员变更。生产默认仍 weighted；跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能仍 OPEN。

2026-12-10 Next（R3b）：在 R3a 重建出的 cut 47 native 状态上启动真实多进程 Meta/Data serving，逐字节读回 target post-cut 文件，并在 native replay/serving 阶段做两次 coordinator SIGKILL；随后 R4 单一 migration→HashiCorp serving→started-rollback→reverse→weighted 组合。禁止复制 target native DB、禁止清旧 weighted source fence；Data 读回前不得把离线 cut 等同 serving 资格。跨机、物理掉电、24h、生产默认与正式性能仍 OPEN。

2026-12-10 Next（R3a native replay）：打开 R2 产生的 reverse 产物，用真实空 native DB 按 journal 重建 namespace/placement/writerlease 到 retained cut 47，并证明三个 native watermark 与 `DomainApplied` 同 cut；禁止复制 target native DB、禁止清旧 weighted source fence，中断必须 fail closed。之后 R3b 启动真实多进程 Meta/Data、逐字节读回 target post-cut 文件、做 native 阶段两次 coordinator SIGKILL；R4 再跑单一 migration→HashiCorp serving→started-rollback→reverse→weighted 组合。生产默认仍 weighted；跨机、物理掉电、24h、正式性能仍 OPEN。

2026-12-10 Next（reverse operator lifecycle 已闭 scoped）：下一步 R3 用真实空 native DB 打开 `migration-authority-reverse` 产物，按 journal 重建 namespace/placement/writerlease 到 retained target cut 47，并逐字节读回 target post-cut 文件；之后启动真实多进程 Meta/Data，再做 native replay/serving 两次 coordinator SIGKILL。禁止复制 target native DB，禁止清旧 weighted source fence。R4 再跑单一 migration→HashiCorp serving→started-rollback→reverse→weighted 组合。跨机、物理掉电、24h、正式性能仍 OPEN。

2026-12-10 Next（R1 primitive 已闭 scoped，HEAD 待提交）：`InspectHashiCorpReverseCut`/`PrepareHashiCorpWeightedGenesis` 已能从 stopped HashiCorp target 的完整 journal 生成新 weighted identity/Raft 组，并对 retained target cut 47 replay 到相同 debug cut。下一步 R2：新增 product CLI `migration-authority-reverse prepare|rollback`，绑定 source target digest/cut/control digests/destination 成员与 native 域清单；destination 必须 no-replace，失败/重试保留 staging 或 quarantine。随后 R3：用真实空 native DB 打开转换结果，重建 namespace/placement/writerlease 到 cut 47，逐字节读回 target post-cut 文件并启动真实 Meta/Data serving；再做双 SIGKILL。禁止把旧 weighted source 清 fence 重启；native DB 不能直接复制，否则 journal 会双 apply。跨机、掉电、24h、正式性能仍 OPEN。

2026-12-10 Next（HEAD `89430831`，五条线复审后）：reverse migration 是 HashiCorp 生产切换的真正剩余门槛。先实现 R0：对 stopped HashiCorp target 的稳定 cut 做离线审计并发布版本化 reverse manifest（source target digest、target engine/cut/head hash、domain watermarks、native DB 摘要、目标成员身份），任何 pending、fence 漂移或摘要不一致都 fail closed。随后 R1：从 target journal 重建新的 weighted genesis，复用 target native DB 并要求与 `DomainApplied` 同一 cut，先在不启动 serving 的单元/进程测试中逐字节读回 target 写入的文件。R2 再加 product CLI prepare/rollback、no-replace、quarantine 与双 SIGKILL；R3 做真实多进程转换+读回；R4 才做 migration→HashiCorp serving→started-rollback→reverse→weighted 单一组合。旧 weighted source 永久只作审计来源，禁止清 fence 后隐式重启。P1 写路径下一步先采生产 10k c8 block/off-CPU；P2/P3/P4 见 docs/multiwriter-five-track-review-89430831-20261210.md。跨机、掉电、24h、正式性能仍 OPEN。

2026-12-10 Next（started-rollback source stability 已闭 scoped）：原 weighted source 在真实四成员迁移→HashiCorp serving→started-rollback→post-closed serving 全程保持逐字节不变且 fence cut 不变，已由 fresh-root 四轮 PASS 覆盖。下一步不得把“恢复 weighted 源”当成隐式 rollback 步骤；必须先设计并实现 reverse migration/merge，或显式验证 target 在 cut 后零写的 operator resume，两者都需 fail-closed 前置检查、真实多进程、双 SIGKILL 与逐字节读回。之后再做单一 migration→HashiCorp serving→started-rollback→reverse 组合。跨机、掉电、24h、正式性能仍 OPEN。

2026-12-10 Next（P1-B 已负向闭合）：file pin 候选完整实现并通过 4 个生命周期测试，但同 ELF 10k c8 交替 A/B wall +2.91%、p50 +5.08%，且并发发布让 fused create/prepare 从 0 降级为 14/25 次 `create_lease_fallback`，已回退并记录。写路径下一步不再从 `Server.mu` 等待入手；若继续优化，必须针对每文件 4 次 Authority/Raft 持久边界做协议级融合或批量，并带 crash-prefix 与同 ELF A/B；不得关闭 Sync/RF3/Lease/CAS。当前优先 P0：真实多进程 migration→HashiCorp serving→started-rollback 组合的剩余“weighted 源恢复”语义。现产品设计在 serving 后不回 weighted（post-cut 写会丢失），需要显式 operator 语义与新的 fail-closed 动作，不能默默恢复。跨机、掉电、24h、正式性能仍 OPEN。

2026-12-10 Next（P2 重建期 ENOSPC 已闭 scoped）：raid10/ec(k4,m2) 的 replacement part ENOSPC 已证明 fail closed + 清障续跑（`-count=3` 0.688s、race 1.326s）。下一步 P2 只余物理满盘/dm EIO 组合、热插拔/撕裂写/缓存掉电、有界 2–4h 持续写与正式性能，均为外部或长时门禁。优先回到 P0 单一真实多进程 migration→HashiCorp serving→started-rollback→weighted 读回组合；P1-B `tryLegacyDirect` file pin 仍需 close/abort/quiesce/retire/evict/generation 竞态、SIGKILL 前缀与同 ELF A/B；P3 有界重连抖动独立评估。跨机、掉电、24h、正式性能仍 OPEN。

2026-12-10 Next（P0 prepare 中断已闭 scoped）：真实产品 prepare SIGKILL 的 fail-closed staging、操作员归档重试、destination 验证与 rollback/重复 rollback 已由 `TestMetaMigrationAuthorityPrepareInterruptProcess` 覆盖（PASS 20.80s，`-count=3` 38.791s，ELF `27fc58b4...`）。下一步优先补 P0 的单一真实多进程 migration→HashiCorp serving→started-rollback→weighted 读回组合；若继续离线迁移，则做 multi-member prepare/rollback 编排中断或显式 incomplete-staging 恢复命令，不能删除未知 staging。P1-B `tryLegacyDirect` file pin 仍是独立提交；必须覆盖 close/abort/quiesce/retire/evict/generation 竞态、SIGKILL 前缀与同 ELF A/B。跨机、掉电、24h、正式性能仍 OPEN。

2026-12-10 Next（P1-B 候选已定位）：`tryLegacyDirect` 在持 `s.mu` 与 `f.mu` 时执行整个 `directHandle`，block/mutex profile 证明 `s.mu` 排队是 leader 的主要非空闲等待（lockContext 68.77s/15s，handleLegacyDirect 50.2% mutex）。下一步实现 file pin：短 `s.mu` 下校验 session/handle/epoch 并 pin，释放后取 `f.mu` 执行 I/O，结束回收；必须覆盖 close/abort/quiesce/retire/evict/generation 竞态，保持唯一锁序，跑 direct/session/ESTALE/孤儿回归、SIGKILL 前缀和同 ELF 10k c8 两轮 A/B，负收益回退。P0 迁移→HashiCorp→started-rollback→weighted 组合仍优先占用独立提交。


2026-12-10 Next（fused lane 覆盖已闭）：O1 的真实 fused whole-file 覆盖已证明（baseline 4 / deferred 2 Authority tx），因此下一步不再按事务数做协议融合。改为在产品 ELF、fresh 三 Meta + 三 RF3 Data、10k×4KiB c8 上同时采 leader/Data CPU、block/off-CPU、`/proc` 等待与 RF3 PUT/Sync 边界，定位 48.6ms p50 的最大等待项；只做一个保留 Sync/RF3/Lease/CAS/确认边界的改动，带 SIGKILL 前缀与同 ELF 两轮 A/B，负收益回退。并行 P0：迁移→HashiCorp serving→started-rollback→weighted 单一组合与 prepare/rollback 进程级中断。


2026-12-10 Next（`4a14a4f3` 执行计划）：先做 P0 单一组合——真实迁移后的 HashiCorp 三/四进程 serving 进入 started-rollback，恢复后启动原始 weighted 源并逐字节读回 pre-cut 数据与新写；随后补 prepare/rollback 的 SIGKILL/重复调用/错误摘要。P0 期间不宣称生产默认切换。之后 P1：在 fs/cluster/files 的 fused whole-file fixture 上登记生产 `RegisterNativeWALSuffix(namespace, writerlease)` 与 `RegisterNativeRangeWALSuffix([placement,namespace], writerlease)`，断言 baseline 4 / deferred 2 次 Authority bbolt 事务并读回；再采 10k c8 block/off-CPU，只对最大等待项做一个保留 Sync/RF3/Lease/CAS 的改动，带 crash-prefix 与同 ELF A/B。P2 真实受控 ENOSPC；P3 有界重连抖动；P4 分区期间成员变更。跨机/掉电/24h/正式性能仍 OPEN。


2026-12-10 Next（网络隔离复审后）：同宿主 netns/iptables/veth 三 gate 已在 `dbf9a2fd` 复验。下一步做分区期间成员变更（隔离一个 voter 后执行 plan/AddVoter/RemoveServer，再恢复并验证 plan/cert/catch-up），以及更长但仍有界的部分分区；跨机与物理掉电继续作为外部阻塞。随后回到迁移→HashiCorp→started-rollback→weighted 组合与写路径 lane/persist 归属验证。

2026-12-10 Next（migration 失败面已闭）：下一步做真实三 Meta 迁移到 HashiCorp 服务后 started-rollback 再回 weighted 的单一多进程组合；同时验证 prepared 源库摘要绑定与 operator 重启。写路径先确认 deferred native/WAL 对当前 lane 的覆盖，再评估协议融合。direct/session 有界重连、网络长分区+成员变更、物理 RAID/EC 仍 OPEN。

2026-12-10 Next（五条线复审后）：写路径先做 lane/range/persist 归属验证，确认 `--authority-deferred-native-wal` 对当前 10k c8 请求是否真正生效；若未生效先修覆盖，再做协议融合，任何改动需 SIGKILL 前缀、冷重放与同 ELF 两轮 A/B。HashiCorp 优先级：process 级 prepare 幂等/错误 digest/staging 冲突注入，再组合真实迁移→HashiCorp 服务→started-rollback→weighted 读回。RAID/EC 转真实满盘/短写/热插拔（若设备可控）；direct/session 做有界重连抖动；网络做长分区+成员变更。默认切换、跨机、掉电、24h、K8s/HSM/远程审计仍 OPEN。

2026-12-10 Next（RAID/EC 短源/ENOSPC 已闭）：下一步优先 HashiCorp 迁移 prepare/rollback 失败注入（中途停止、重复 prepare、错误 digest、重复 rollback、重启后 rollback）与 started-rollback 生产 operator 组合；写路径按 pprof 结论转向 Authority 每文件 4 次持久边界，先证明 O1 是否真正覆盖当前 legacy/write-close lane，再决定协议融合；不得关闭 Sync/RF3/Lease/CAS。direct/session 与跨机/掉电/24h 仍 OPEN。

2026-12-10 Next（lockContext 负结果）：固定 1ms 轮询改为 25µs→1ms 自适应在 10k c8 两组交替 A/B 中 wall +0.17%、p50 -0.99%、p99 +6.2%，已回退。下一步不再调 polling；先审计 `tryLegacyDirect`/`direct.publish_commit_close` 在 `Server.mu`+`f.mu` 下跨越 external snapshot、Authority、RF3 publish 与 native close 的串行窗口，设计 lease/file pin 与会话关闭/Quiesce 竞态，再决定是否实现。必须新增 close/abort/quiesce 竞态、SIGKILL 前缀与同 ELF A/B；负收益仍旧回退。HashiCorp 生产 prepare/switch/rollback、started-rollback 生产 operator、RAID/EC 物理短写/热插拔、direct/session 24h、跨机与掉电仍 OPEN。
2026-12-10 Next（block profile 工具已就绪）：在 clean HEAD 构建产品 ELF，用 `meta|data --pprof-listen ... --pprof-block --pprof-mutex` 对 10k×4KiB c8 同时采集 leader/Data CPU、block、mutex 与 `/proc` 等待；只按最大实际阻塞项做一个保留 Sync/RF3/Lease/CAS 的优化，并带 crash-prefix 与同 ELF A/B。随后回到 HashiCorp 生产 prepare/rollback、started-rollback、RAID/EC 在线故障、direct/session 门禁。
2026-12-10 Next（写路径墙钟归因）：Authority deferred journal 同 ELF A/B 仅约1.17% wall 中位改善且接近噪声，flag 保持默认关闭。下一步对 10k c8 的 leader Meta 与一个 Data 同时采集 block profile、scheduler/off-CPU 或等价等待证据，并记录每文件 RF3 PUT/Sync、Authority apply、RPC 往返和锁等待；先定位 wall 瓶颈再改代码。不得以低 Data CPU 推断 Data 不在关键路径，也不得关闭 Sync/RF3/Lease/CAS。随后推进 HashiCorp production prepare/rollback 演练。
2026-12-10 Next（O1 产品 A/B）：实现已提交的 default-off deferred native/WAL journal 需要同一产品 ELF、fresh weighted 三 Meta+三 RF3 Data、10k×4KiB c8 的 off/on 配对；记录 wall/p50/p95/p99、Authority proposals、tx 数、Raft fsync、native Sync、WAL stage/publish、失败/读回、report SHA 与二进制 SHA。只有 confirmed 边界、RF3、lease/fence/CAS 全部不变且收益可重复才考虑 default；负收益保持关闭并写负结果。之后 P2：HashiCorp `migration-authority prepare|rollback` 生产演练和默认 weighted/HashiCorp 配置 fail-closed 校验。
2026-12-10 Next（O1）：写路径 profile 已完成（docs/writepath-profile-4ebfedb4-20261210.md）：每个 native range 两次 Authority bbolt 事务，每 whole-file 四个 commit，bbolt fdatasync 14.4%，Data 非瓶颈。下一步实现显式 opt-in 的 deferred native-range journal：native Apply/Sync 后一次性写 journal+applied；失败路径仍写 journal+Pending；崩溃由 Raft 日志重放。先加 SIGKILL 窗口测试（apply 前、native 部分、WAL staged、final tx 前、final tx 后）和内存 Pending 阻断并发提案测试，再做同 ELF 10k c8 A/B；负收益回退。不得关闭 Sync/RF3/Lease/CAS。
2026-12-10 Next（P1 写路径 profile）：五条线 current-HEAD 复验已完成（见 docs/multiwriter-five-track-review-4ebfedb4-20261210.md）。下一步先在 clean `4ebfedb4` 上跑 1k/10k writepath c8 并采集 Meta/Data pprof（≥30s），把时间归因到 Authority journal/applied、Raft fsync、namespace native bSync、writerlease、placement、Data RF3 HTTP/fsync 与锁等待；只对最大项做一个改动，带 SIGKILL crash-prefix 测试和同 ELF A/B，负收益回退并记录。禁止关闭 Sync/RF3/Lease/CAS 换吞吐。之后 P2 HashiCorp prepare/rollback 生产演练与默认 weighted/HashiCorp fail-closed 配置校验。
2026-12-10 Next：direct/session 剩余门禁已复验（supervisor 换主/客户端重连 count3、reconnect/ESTALE count3+race）。五条线当前 scoped 证据已齐，下一步转入写路径结构优化：先为跨 domain group-apply 写 crash-prefix 证明（每条命令 Apply，range 末一次 Authority state Save/Sync；部分 Apply 未发布时重启重放），不得关闭 Sync/RF3/Lease，不得合并 namespace native bss 确认。随后评估 HashiCorp 生产默认切换的 offline migration executor/rollback 演练。物理 RAID/EC、跨机、掉电、24h 仍 OPEN。
2026-12-10 Next：RAID/EC 双设备在线 EIO 已在 clean `4ebfedb4` 复验（四布局 3.11s，失败 cut 保留、整组 fail closed、清障后同 sidecar complete）。RAID/EC 剩余项只余物理热插拔/短写/撕裂写/缓存掉电、跨机、24h 与正式性能。紧接着做 direct/session 剩余门禁复验（真实 supervisor 换主+客户端重连、files reconnect/ESTALE 定向），随后评估跨 domain group-apply crash-prefix。不得把同宿主 dm EIO 当物理故障或跨机资格。
2026-12-10 Next：生命周期两条线已在 clean `4ebfedb4` 复验（HashiCorp 审批组合 11.20s、四成员 started-rollback 11.06s），下一步做 direct/session 剩余门禁复验：真实 supervisor 换主/客户端重连 `TestMetaSupervisorRealFenceReplacementAndClientReconnect`（需 `CPFS_SUPERVISOR_BINARY` 与 disk4 TMPDIR）以及 `fs/cluster/files` 的 reconnect/ESTALE 定向测试，断言旧 writer/handle/plan 拒绝、旧 mapping 不复活、孤儿不覆盖已提交映射、fresh 写读回。之后评估跨 domain group-apply 的 crash-prefix 设计，必须保持每命令 Apply/Sync 与确认边界。生产默认切换、跨机、掉电、24h、物理 RAID/EC 仍 OPEN。

2026-12-09 Next（五条线，HEAD `2ba91fa7`）：先跑当前 HEAD 的10k产品写路径 c=1/c=8（0失败、全量读回、RF3关联、p50/p99、proposals/entries/meta-syncs），再跑 group-commit off/on 同 ELF 配对；默认保持关闭，除非多轮证明净收益。之后才评估 create+lease+begin+prepare 融合的 crash-prefix 设计。HashiCorp 生产默认切换、K8s/operator、HSM/KMS、远程审计、started-rollback >4成员/统一drain、物理 RAID/EC、跨机、掉电、24h、正式性能仍 OPEN。见 docs/multiwriter-five-track-review-2ba91fa7-20261209.md。
2026-12-10 Next：group-commit A/B 已闭合为负面（on c1/c8 66.448/118.629 vs off 77.845/130.398），默认关闭。下一步做写路径结构优化：先为跨 domain group-apply 设计“每条命令 Apply + 整个 range 一次 Authority state Save/Sync”的 crash-prefix 证明，目标是减少 c8 的重复持久边界；不得关闭 Sync/RF3/Lease，不得合并 namespace native bss 确认。随后才评估 create+lease+begin+prepare 跨 range 计划状态。物理 RAID/EC、跨机、掉电、24h、K8s/operator 仍 OPEN。

2026-12-09 Next（五条线，基于 `d28dcf15`）：direct/session 客户端级 ESTALE 恢复已闭合 scoped（旧 writer 重连、旧 handle/plan 拒绝、孤儿不覆盖已提交映射、fresh 写读回）。下一项按优先级推进 RAID/EC 100k 有界长稳态与重建期持续写，随后 hash/approval/audit/cert/started-rollback 的生产组合；仍不得把同宿主、SIGKILL、netns 或缩短 TTL 当跨机/掉电/24h/正式性能。

2026-12-09 Next（五条线，基于 `524a6f18`）：10k 产品写路径矩阵已完成并记录（K=8 1.658x、c8 1.695x，0失败/全读回）；下一步补 direct/session 客户端级 ESTALE 恢复产品断言（旧 writer 重连、旧 mapping 不复活、孤儿不覆盖已提交映射），随后 RAID/EC 100k 有界长稳态与重建期持续写独立轮次。不得把同宿主矩阵当100k/1M、32writer尾、跨机或正式性能。

2026-12-09 Next（五条线，基于 `ce8f7aac`）：old/current 2×(1k/10k) 已在 `156a34a0` 产品树上 PASS 并写入 docs；下一项转到写路径 K=8 产品多进程 10k/1 writer 与 8 writer 独立配对矩阵，之后 RAID/EC 有界长稳态、direct/session 客户端 ESTALE 恢复。仍不得把同宿主 1k/10k 当 100k/1M 或正式性能。

2026-12-09 Next（五条线，基于 `52b637ea`）：四成员 started-rollback 已在同宿主真实 systemd transient unit 下闭合 scoped（含 control-only 与 post-closed）；下一项是 K=8 产品多进程 10k/1 writer 与 8 writer 独立配对矩阵，随后 RAID/EC 有界长稳态和 direct/session 客户端 ESTALE 恢复。不得把同宿主 systemd 当 K8s/operator，不得把 1k/10k 当 100k/1M 或正式性能。

2026-12-09 Next（五条线，基于 `ae78beed`）：membership approval 换主/重启旧 token 负例已闭合 scoped；下一项是四成员 migrated started-rollback 交给真实 systemd transient unit 外部 supervisor，覆盖 target stop、control-only、quarantine、End 与 post-closed 写读；随后 K=8 产品 10k/8 writer、RAID/EC 有界长稳态、direct/session 客户端 ESTALE 恢复。不得把同宿主 systemd 当 K8s/operator，不得把 1k/10k 当 100k/1M 或正式性能。

2026-12-09 Next（五条线，HEAD `156a34a0`）：先完成运行中的 old/current 2×(1k/10k) 独立验证并记录；然后按 `docs/multiwriter-five-track-review-156a34a0-20261209.md` 执行：真实换主后旧 membership approval token 拒绝、四成员 started-rollback × 真实 systemd supervisor、K=8 产品 10k/8 writer、RAID/EC 有界长稳态、direct/session 客户端 ESTALE 恢复。不得把同宿主 systemd 当 K8s/operator，不得把 1k/10k 当 100k/1M 或正式性能。

2026-12-09 Next（write path）：产品多进程 K=8 deferred-grant A/B 已在 1k 文件、1 writer 上完成（中位 +11.92%，scalar 持平）；下一步扩到 10k、8/32 writer 并记录 p99/尾延迟，同时确认 32 writer 的 Data 容量边界。不得把 1k 同宿主诊断当正式性能。

2026-12-09 Next（membership approval）：四进程真实 approval-required 生命周期已 PASS（add/remove/plan/certificate、leader SIGKILL/重启）；下一步补 leader 切换后旧 token 明确拒绝的负例，并把 K8s/operator 编排、远程审计汇聚与 CA/HSM 策略纳入生产演练。不得把单进程内存 token 说成分布式双控。

2026-12-09 Next（HashiCorp 生产运维）：本地 Meta admin 审计已落地；下一步是双人审批（两个独立 admin 身份的 plan/approve，或外部 KMS/HSM 签名策略）、远程审计汇聚与轮转，再把 systemd/K8s supervisor 组合进 started-rollback。不得把本地 append-only 文件称为防篡改或合规审计。

2026-12-09 Next（write path）：K=8 begin/prepare deferred generation grants 已通过同宿主三 voter/三 RF3 Local A/B（8 writer 中位 +6.05%，issuer-calls/op 8→1）。下一步做产品多进程 CLI/ELF 的 K=8 对照，并继续拆每文件 write lease/placement/namespace 固定成本；32 writer 的 Data 容量边界单独验证。不得把本轮 fixture 数字当正式性能。

2026-12-09 Next（production rollout）：证书运行时轮换的同宿主产品链已闭合，下一步是将启动文件替换、双人审批/审计、CA/HSM 轮换、systemd/K8s supervisor 和跨机网络纳入生产演练；不得把同宿主 loopback SIGKILL 当跨机或掉电证据。

2026-12-09 Next（certificate rotation operations）：v2 plan 的离线 authoring 已由 `server membership-plan --peer-certificate-sets` 覆盖；下一步实现 admin-only 运行时换证 RPC/CLI（显式 cert/key 文件、要求 live v2 double-pin plan），再用真实三进程产品 ELF 做 double-pin plan→逐进程换证→写读→leader SIGKILL→new-only plan 拒绝旧证书。不得把 plan 文件生成当运行时轮换证据。见 docs/hashicorp-certificate-rotation-20261209.md。

2026-12-09 Next: certificate hot rotation kernel is scoped-pass in `utils/hashicorpraft` (v2 plan sets, atomic leaf+hello, Node.InstallLocalCertificate), with an in-process three-Node gate plus a real three-child-process loopback gate that rotates all leaves, SIGKILLs the leader, requires a replacement commit, and rejects an old-client-certificate dial after the new-only plan. v2 startup assembly is wired in `cmd/cluster`. Next independent step: add an operator-facing authenticated admin RPC/CLI that stages a v2 overlap plan and installs a new leaf/key from explicit files, then run the real product multi-process lifecycle with rollback window, cross-host, physical power-loss, 24h retention and formal performance. See docs/hashicorp-certificate-rotation-20261209.md.

2026-12-09 Next: K=8 cold-slot placement prime is scoped-implemented and tested on the same-host three-voter/three-RF3-Local fixture: `Store.PrimePrepareVolumes` merges cold volume allocation into one placement range while per-file Prepare/lease/fence/CAS/RF3/`durable_closed` stay scalar. Cold 64-slot single-writer A/B median 201.7→212.7 files/s (+5.45%), placement-tx 0.371→0.191; warm 256x and 8-writer lanes show no throughput claim. Next: wire this into a real product multi-process CLI/ELF lane and rerun cold/steady K=8 plus 32-writer; keep the steady bottleneck (per-file writerlease/begin Tx, Data RF3 HTTP/GC), cross-host, physical power loss, 24h retention and formal performance OPEN. Do not treat this fixture A/B as formal performance evidence.

2026-12-09 Next（RAID/EC 物理边界）：双成员真实 loop+dm EIO 四布局已闭合：raid10/raid50 各自失去整组读、raid60 双 parity 重建读回、EC(k4,m2) 剩余四成员读回；失效组写 fail closed，完整组写成功，恢复后同 sidecar 收敛（28/28、24/24）。下一步只剩物理热插拔/短写/撕裂写/控制器或盘缓存掉电、跨机、24h 与正式性能；不能把同宿主内核 EIO 当物理故障资格。见 docs/array-rebuild-dm-second-fault-20261209.md。

2026-12-09 Next（RAID/EC 物理边界）：双成员真实 loop+dm EIO 已在 raid10 与 ec(k4,m2) 闭合（第二个故障在首轮 failed sidecar 持久化后发生，恢复后同 sidecar 28/28、24/24 收敛），并修复了整组 inventory 丢失时错误发布 complete 的 fail-open。下一步补 raid50/60 少量布局、物理热插拔/短写/撕裂写/控制器或盘缓存掉电、跨机、24h 与正式性能；不能把本轮同宿主内核 EIO 当物理故障资格。见 docs/array-rebuild-dm-second-fault-20261209.md。

2026-12-09 Next: the W1/W2/W3 deletion-fence work is already present at base `b79a1609`; this round's only code delta is the W3 integration fix that lets `BindAuthorityIdentity` use the generation-only admission during an active fence, then installs the full publication admission before Files opens. Next: re-run the real three-process gate under repeated and cross-host conditions, keep 24h retention and formal performance OPEN, and do not use this same-host result as a cross-host or power-loss qualification. See docs/deletion-fence-meta-activation-bind-20261209.md.

2026-12-09 Next: direct/session pending-range gate is scoped-pass on same-host real processes at `e805595e` source (product ELF `83382408…`, roots `mw-direct-pending15/16/17-20261209`). After cherry-pick, rerun the focused test at the new main HEAD; keep cross-host, physical power loss, 24h retention, production supervisor and formal performance OPEN. The test-owned append relay is not a network partition and SIGKILL is not power loss.
2026-12-09 Next: Data bounded admission queue is closed scoped at the production 16-slot default — 8/32 writer whole-file K=8 now pass (32-writer off 260.1/271.6/284.7 files/s across 64x repeats), but this is a same-host fixture. Next: run the real multi-process product lane with explicit/default Data slots, measure tail latency and cross-Client behavior, and keep v4 out of any throughput claim until repeats show a win. FUSE deferred-create aggregation, cross-host, physical power loss, 24h and formal performance remain OPEN.

2026-12-09 Next: the HashiCorp serving-drain lifecycle now runs under real systemd transient units (three Meta + three RF3 Data; `-count=3` PASS 20.420s, `ppid=1` and InvocationID evidence), closing the external-service-supervisor gap without claiming Kubernetes/operator or dual-control approval/audit. Next HashiCorp production items: real migrated-target four-member cold restart + started-rollback (in progress), certificate hot rotation, and a dual-control approval/audit drill. Keep cross-host, physical power loss, 24h retention and formal performance OPEN.

2026-12-09 Next: 32 writer K=8 v4 在延长确定性容量重试后已能 PASS，但单次64x中 files/s 与 p99 没有优于 off；下一步做重复轮次/生产默认 Data 16 槽的独立准入压测，不得把 fixture 128 槽外推为生产或正式性能。RAID/EC 普通 Put partial-record 已由既有测试覆盖，重建路径 record-EIO 已补，不重复。

2026-12-09 Next: RAID/EC rebuild × commit-record replica EIO now passes scoped on real Local raid10/ec; do not repeat it. Remaining RAID/EC work is physical device EIO/hot-swap/torn-write, sustained long-steady matrix and cross-host/power-loss, which stay OPEN.
2026-12-09 Next: v4 K=8 is qualified only at 8 writers; fix or explicitly bound the 32-writer Data-service capacity/backpressure cell before any 32-writer claim. Keep entries/file interpretation separate from range command count; do not call the 8-writer +3–5% a formal result.
2026-12-09 Next: 100k raid10+ec parallel rebuild matrix now passes at `de834d07` (200k objects/layout read back, Failed=0). Next use the 100k result only as a bounded same-host diagnostic; do not close physical EIO/hot-swap/torn-write, cross-host, power loss, 24h or formal performance. Investigate the retained old `seed/076164` missing-part root only if it reproduces; never delete the negative evidence.
2026-12-09 Next: use `array rebuild --rebuild-workers 8` for the bounded 100k raid10+ec matrix; keep the pre-fix EC `seed/076164` failure in scope and do not treat the CLI knob as a durability or throughput guarantee.
2026-12-09 Next: RAID/EC parallel rebuild is scoped-pass on 5,000 objects; run the bounded 100k raid10+ec matrix with `CPFS_ARRAY_REBUILD_BENCH_WORKERS=8` and revisit the retained 100k EC failure at `seed/076164`. Do not call it formal performance or physical fault evidence. Keep physical EIO/hot-swap/torn-write, cross-host, power loss and 24h OPEN.
2026-12-09 Next: writerlease v4 batch release is implemented and wired behind an all-voter v3+v4 barrier; real three-voter/three-RF3 Local tests pass. Next run the product K=8 journal-shape test (one writerlease command instead of eight), then the native crash-prefix matrix before/after native apply and `durable_closed`, then a matched 8/32-writer A/B against per-lease v3. Keep cross-host, power loss, 24h and formal performance OPEN. See docs/writepath-release-batch-v4-20261209.md.
2026-12-09 Next: migrated-target effective membership projection is now in place (plan-bound identity fields, live-plan peer resolution, snapshot producer coverage). Next run the real product drill: start from a migrated three-member target with `hashicorp-target.json` + conversion receipt, AddVoter meta-4 with an identity-carrying plan r2, cold-restart all four processes, then run started-rollback across the four-member target. Until that runs, keep the product cold-restart row OPEN. Also keep production supervisor/approvals, certificate hot rotation, cross-host, power loss, 24h and formal performance OPEN.
2026-12-09 Next: B4 post-`closed` serving is closed scoped: real three-process chain, full Meta restart from verified control roots, exact fence clear, pre-cut reads and new write PASS 12.53s. Next independent items: A2 snapshot CLI dispatch, A6 external supervisor, B5 >3 members / dynamic membership; then network isolation majority loss, RAID/EC online fault, direct/session gates and write-path group commit. Keep cross-host, power loss, 24h and formal performance OPEN.
2026-12-09 Next: cold startup now replays the exact End hold-release fence reinstall. Next run the real three-process started-rollback lifecycle through `closed`, restart the verified control roots as full Meta, clear the exact ended fence, and prove pre-cut reads plus a new write. Keep cross-host, power loss and formal performance OPEN.
2026-12-09 Next: full Meta startup now accepts an application-equivalent newer operator snapshot without rewriting native participants. Next run the real three-process started-rollback lifecycle through `closed`, restart the verified control roots as full Meta, clear the exact ended fence, and prove pre-cut reads plus a new write. Keep cross-host, power loss and formal performance OPEN.
2026-12-09 Next: started-rollback target inventory is now bound to a version 2 stable projection (identity/bootstrap over the target digest), while the full observed inventory remains the control-copy baseline. Next independent step is B4: after the real product chain reaches `closed`, restart the quarantined target/control root under an explicit engine/root plan, verify pre-cut files read back, write a new file, and prove the restored cluster serves without reusing the ended operation token. Run the full v2 product lifecycle at the same HEAD. Keep cross-host, power loss and formal performance OPEN.
2026-12-09 Next: server-side follower drain forwarding is now closed scoped. Next HashiCorp production step is dynamic AddVoter/RemoveServer (manifest + mTLS pin update, >3 members) or an external production supervisor/approval/audit drill; do not treat the test-owned supervisor as systemd/K8s/operator. Keep cross-host, power loss, 24h and formal performance OPEN.
2026-12-09 Next: run a paired product off/auto matrix after concurrent coalescer dispatch at the new HEAD: 1k and 10k, c=1/2/4/8, flat and 32-parent, shared Client and separate processes, with `durable_closed`/rejected/unknown, full readback, proposals/entries/meta commits/syncs. The 32-parent shape now has a real concurrent path but only fixture-level evidence; do not claim product or cross-host performance. Keep cross-host, power loss, 24h and formal performance OPEN.
2026-12-09 Next: the `auto` coalescing default is now mixed-version safe but still lacks a no-peer guard and a paired product matrix. Add singleton fast-path/concurrent dispatch so c=1 and 32-parent shapes cannot serialize behind the 25µs queue, then run paired off/auto 1k and 10k (c=1/2/4/8, flat and 32-parent, shared Client and separate processes) with durable_closed/readback counters before any further performance claim. Multi-parent K≤8 batching remains the next structural write-path step; do not claim the stale create+lease/begin+prepare fusion, because `Store.Prepare` is local and has no per-file Authority range. Keep cross-host, power loss, 24h and formal performance OPEN.
2026-12-09 Next: exercise `server snapshot create` against a real three-process HashiCorp Authority (leader plus follower to observe generation/index) and retain the returned SHA-256; then add server-side follower drain forwarding for `authority.serving_drain.begin` with exact term/leader validation and one-mutation RPC coverage. Keep cross-host, power loss, dynamic membership and formal performance OPEN.
2026-12-09 Next: run the full started-rollback product CLI chain at the new HEAD and verify a second `started-rollback-owner-proof` invocation after `target_stopped` is a true no-op; then address the remaining target-inventory provenance gap by binding the target proof to a prepare-time stable projection of `intent.TargetStateDigest` (excluding volatile Raft bytes) with a reject test for stable-projection drift. Keep cross-host, power loss and formal performance OPEN.
2026-12-09 Next: run the 25µs product coalesce matrix at 10k files (four cells, 40k operations) with the same HEAD ELF and separate fresh clusters, then decide whether the `auto` default needs a low-concurrency guard; do not use the unpaired c=1/c=2 diagnostic as a no-regression claim. After that continue the write-path queue: create+lease+begin+prepare fusion, then cross-writer proposal group commit only with a committed/Pending crash-prefix proof. Keep cross-host, power loss, 24h and formal performance OPEN.
2026-12-09 Next（RAID/EC）：有界重建窗口持续写基准已跑通（raid10 836.3、ec 580.9 concurrent files/s，均为同宿主单次诊断）。下一刀应做“重建窗口 + 第二成员故障恢复后 pending 收敛 + 提交记录主发布失败”的组合矩阵，并保持普通 Put/Get、Sync、RF3、Lease 边界不变；物理 EIO/热插拔/撕裂写仍需真实设备证据，不能用目录替换冒充。
2026-12-09 Next（HEAD c79a24b0 复核后）：五条线中四条既有 scoped 门禁已在本产品 ELF 上重跑通过；写路径 fused release 证明 proposal 2.27→2.01 但 entries 4.27→5.01、吞吐未显著变化，不能宣称净收益。下一批实现优先级：(1) HashiCorp server 端 follower drain forwarding 或生产 supervisor/审批；(2) 动态 AddVoter/RemoveServer 与 >3 成员；(3) started-rollback 用生产 supervisor 组合；(4) RAID/EC 有界长稳态矩阵与 commit-record convergence；(5) direct/session 24h retention 组合。所有跨机/掉电/24h/正式性能仍为外部阻塞。
2026-12-09 Next（HashiCorp 生产边界）：drain CLI 已能从配置种子安全发现 leader（只读 status，最高 term 唯一 leader，mutation 只发一次）；但 server 端 follower forwarding 仍 OPEN。下一步优先级：(1) 评估/实现 Meta admin RPC 的 leader forwarding（不能靠客户端重放掩盖 indeterminate）；(2) 生产 supervisor systemd/K8s/operator 编排与双人审批/审计；(3) 动态 AddVoter/RemoveServer 与 >3 成员。started-rollback 需用同一 supervisor 重跑完整生命周期。之后 RAID/EC 长稳态与 direct/session 组合。跨机、物理掉电、24h、正式性能仍为外部阻塞。
2026-12-09 Next（fusion 之后）：proposal 下降已由同宿主 fixture A/B 证实（2.27→2.01），但 entries 上升（4.27→5.01）、吞吐未显著变化，因此不再把“融合”当作净优化宣传。下一步二选一：先用产品多进程 direct profile 复测 fused/off，或直接补 Files 级 namespace 冲突（range 不提交、release 不生效）与 committed 后 SIGKILL 重放；随后转到用户关心的 HashiCorp follower drain forwarding/生产 supervisor、started-rollback supervisor 组合、RAID/EC 长稳态、direct/session 组合。未证明净收益前不扩大融合范围。跨机/掉电/24h/正式性能仍 OPEN。
2026-12-09 Next（写路径 fusion A/B，HEAD 含 fused release）：产品接线已提交，单文件/批次最终 range 已携带 exact v3 release。下一步先跑真实三 voter + 三 RF3 Data 的 8/32 writer A/B（disk4 隔离根），记录 `proposals/file`、`proposal-entries/file`、`meta-syncs/file` 与 files/s；预期 proposal 从 2.28 降到约 2.0 但未实测不得声明，若回退/不确定必须保留旧路径。随后补 Files 级 namespace 冲突（整个 range 不提交、release 不生效）与 range committed 后 SIGKILL 的重启重放。之后按五条线优先级推进：HashiCorp follower drain forwarding/生产 supervisor、started-rollback supervisor 组合、RAID/EC 长稳态、direct/session 组合。跨机、物理掉电、24h、正式性能仍为外部阻塞。
2026-12-09 Next（写路径 fusion）：relocatable-release 全员 capability 门禁已提交（真实三 voter：缺一 voter 即 false，quorum 不能绕过；失败不追加 Raft 条目）。下一步产品接线：weighted 时把 `RegisterNativeRange(placement, namespace)` 改为/补充 `RegisterNativeRangeWALSuffix([placement,namespace], writerlease.Domain)`，`Files` publish 在 `RelocatableReleaseReady` 为真时携带 exact v3 release；namespace 冲突时整个 range 不提交、release 不生效；成功后抑制重复 cleanup；capability 缺失保持旧双提案路径。测试覆盖 committed/Pending 崩溃前缀、fence 前进后 absent-token、RF3/Sync/CAS/admission 不变。之后再跑 8/32 writer A/B，未实测前不得声明性能收益。
2026-12-09 Next（写路径 fusion）：writerlease v3 relocatable release 原语已提交但未接线。下一步实现全员能力/版本门禁（混合成员必须拒绝发出 v3，保持旧二进制可加入滚动升级），把 production `RegisterNativeRange` 从 placement+namespace 扩成三域并只在门禁通过时选新 pattern；在 publish 路径携带 exact release，证明 namespace 冲突时 release 不生效、range 提交后崩溃重放只删一次、fence/epoch/CAS/RF3/Sync 不变；然后重跑 8/32 writer A/B 并记录 proposals/file 与崩溃前缀证据。未完成前不得把原语当作可用优化或宣称 proposal 下降。
2026-12-09 Next（写路径）：create-with-lease 异步 cleanup 已做有界 25ms 合并（仅兄弟 create 在飞时），8×64 同宿主从 94.60/98.37 到 101.1/106.7 files/s，proposals 3.006→2.28/file，Sync/RF3/Lease 未变。下一步不是继续放大窗口（100ms 仅 2.09 proposals），而是消除 release proposal 本身：把 release 与 `placement + namespace` 发布放进同一有序 range。writerlease 事件当前要求 domain-global epoch=`state.epoch+1`，共享 range 会与并发 acquire 竞争成毒条目；需要新增可重定位/条件释放事件语义（仍校验 exact id+record epoch+fence），并给出 committed/Pending 崩溃前缀与重启重放证明，然后重跑 8/32 writer。之后按五条线优先级继续 HashiCorp 生产 operator/supervisor 与动态成员、started-rollback >3 成员编排、RAID/EC 在线故障长稳态、direct/session 24h 门禁；跨机、物理掉电、正式性能仍是外部阻塞。
2026-12-09 Next（写路径）：10k 产品证据已补齐（off 107.78/142.48/156.21/159.72 files/s，on 97.01/127.25/145.78/207.30；只有 8 线程 1.30x 且 p99 116→90 ms，1–4 线程慢 7–10%）。默认保持关闭，产品启用必须限定高并发/同父目录并显式声明。下一步若继续写路径：先为 FUSE 设计 deferred-create + first-window 两阶段（Create 延迟、写聚合到 K<=8 create/prepare/publish、Close/Sync 提交），并给出未知 ACK、取消、崩溃前缀与重放证明；然后才是 100k、32+ writer 尾延迟与队列策略。不得把 mount 基线或 1k/10k 外推成正式性能资格，也不得用关闭 Sync 换吞吐。
2026-12-09 Next（写路径 fusion 内核）：Authority 已有 `RegisterNativeRangeWALSuffix`，可把 `placement+namespace` 与 WAL-only release 尾部放进一次 completion；测试证明 K1/K8/K62 下 2 tx 覆盖全 range、原始 journal 不变、native/WAL 失败前缀与 scalar 重放正确。下一步先把 writerlease v3 改成“fence 已前进或记录已不存在即视为已满足、ID 仍存在但 owner/epoch/fence 不同仍 fail closed”，再让 Files publish dependency 追加 exact `RelocatableReleasePayload(l.durable)`，成功后抑制 cleanup worker 重复释放；同时加全员 capability/manifest 门禁与 namespace 冲突不生效、committed/Pending 崩溃重放测试。最后重跑 8/32 writer A/B；未接线前不得宣称 proposal 下降。见 docs/authority-native-range-wal-suffix-20261209.md。
2026-12-09 Next（写路径 fusion）：v3 已满足语义已补齐 —— absent exact token 成功 no-op、ID 复用仍 fail closed、future fence 拒绝；writerlease 13.588s/race 1.035s PASS。下一步在 Files `publishCommitCombinedMode` 的 dependency 里追加 `writerlease.RelocatableReleasePayload(*l.durable)`，成功后设置 `releaseFused` 让 `dropLease` 不再排队重复释放；同时把 `cmd/server` 的 `RegisterNativeRange` 换成 `RegisterNativeRangeWALSuffix([placement,namespace], writerlease)` 并加全员 capability 门禁（fence 迁移集合保持 subset 语义）。必须测试 namespace 冲突时整个 range 不提交、release 不生效；range 提交后崩溃重放只删一次；RF3/Sync/CAS/admission 不变；最后跑 8/32 writer A/B 并记录 proposals/syncs。未完成前不宣称性能收益。

2026-12-09 Next（写路径）：真实 kernel FUSE 基线已闭合 scoped（c=1/2/4/8 = 64.73/107.73/113.35/113.13 files/s，c=4 后饱和，p99 18→76 ms），并确认现有 coalescer 不覆盖分离 FUSE 写。若继续写路径，下一刀必须是 FUSE 侧 deferred-create + first-window 两阶段（Create 延迟、写内容聚合成既有 K<=8 create/prepare/publish、Close/Sync 提交），并给出未知 ACK、取消、崩溃前缀与重放证明；随后才是 10k/100k 与 32+ writer 尾延迟/队列策略。不得把 mount 基线当作 coalescing 收益，也不得用关闭 Sync 换吞吐。

2026-12-09 Next（写路径 P0 后续）：coalescing 已 opt-in 并可复现 2.07x/1.71x；下一步先在 FUSE/Afero/NBD 的产品 Client 接线上做有界开关与 1/8/32 writer 真实多进程 A/B，再决定默认窗口/容量，不改变 `durable_closed` 边界。随后做 phase/domain 归因：exploit 已合并的 range，但任何 create+lease、prepare+final 或跨 domain 单事务收敛都必须先给出 committed/Pending 崩溃前缀与重启重放证明；group commit 的 same-domain `ErrGroupCommitDomainConflict` 仍未解。32 writer 的组间串行 p99 与 9+ 组队列策略需单独调优，不得用关闭 Sync 或未证持久化换吞吐。HashiCorp follower drain forwarding/生产 operator、started-rollback supervisor 组合、RAID/EC 物理 EIO/长稳态、direct/session 24h 组合按原优先级继续；跨机/掉电/正式性能仍是外部阻塞。
2026-12-09 Next（五条线顺序，HEAD acfed92a）：P0 写路径 opt-in 服务端 scalar coalescer（复用 K=8 batch，保逐请求 lease/fence/CAS/RF3/durable_closed），用真实 1/8/32 writer A/B 与失败隔离测试决定是否默认化。随后 P1 phase/domain 归因与有崩溃证明的固定成本收敛；HashiCorp 运维边界（follower drain forwarding -> 真实 operator supervisor -> 双人审批审计 -> 动态成员）；用该 supervisor 重跑完整 started-rollback；RAID/EC 做有界 100k 长稳态矩阵，物理 EIO/热插拔等设备；最后复跑 direct/session 组合。跨机、物理掉电、24h、正式性能仍是外部阻塞，禁止用 loopback/SIGKILL/netns/缩短 TTL 冒充。复核见 docs/multiwriter-five-track-review-acfed92a-20261209.md。
2026-12-09 Next: Files retirement ACK 已用 scoped hold 闭合，通用 RPC Close 语义未变。下一步继续 external-supervisor 的生产编排边界（systemd/Kubernetes/operator、双人审批）、follower drain forwarding、动态 AddVoter/RemoveServer、>3 成员，以及跨机/物理掉电证据；不得用同宿主 supervisor 代替生产 operator。
2026-12-09 Next: external-supervisor drain 的 applied-but-ACK-lost 窗口已由 scoped retirement hold 闭合，不再重做。下一步推进生产 systemd/K8s/operator supervisor、follower drain forwarding、动态成员、跨机、掉电、24h 与正式性能。
2026-12-09 Next: RAID/EC 的“显式 unavailable + 重建 + 在线写”已由 `TestArrayRealLocalOnlineFaultWritesDuringRebuild` 收口（real Local，注入 detach）。下一步不要重复注入同一故障；优先补 commit-record 主发布后失败收敛策略、长稳态重建吞吐与真实设备 EIO/hot-swap/torn-write，其中物理设备属外部阻塞。随后按用户关注顺序推进：HashiCorp 生产切换的真实外部 supervisor drain/stop/restart 编排，started-rollback >3 成员与 target quarantine/End 组合，写路径 create+lease / domain-state 融合（保留逐 caller 确认与 Sync），以及 direct/session 在“receipt 已提交但 range 未提交”时发生真实 leader switch 的剩余门禁。不要用 loopback/同宿主冒充跨机，不要触碰 `/data1`。

2026-12-09 Next: the drain×hold three-process rollback lifecycle is now closed scoped — hold-aware begin, drained-leader SIGKILL, same-root restart with a Last/Committed/Applied catch-up before removing the replacement, term-3 drained-leader election (503), exact drain End that preserves the fence/token, a fail-closed all-voter hold End while a member is down, rejoin, token-free hold End, exact fence clear, reactivation and post-clear/pre-fence readback (`-count=3` 5.11/4.91/4.78s, race 6.060s). Next independent step per the user's five tracks: (1) HashiCorp production hand-off — an external supervisor/operator drill where a manager process performs stop/restart, then a real dynamic membership change (add/remove a third Meta) with engine identity and snapshot paths; (2) started-rollback — >3-member choreography and a unified fence/hold drain protocol including target quarantine/End; (3) write path — fuse create+lease or thread planned domain state with crash-prefix/restart replay, never disabling Sync; (4) RAID/EC — physical or injected EIO/hot-swap combined with sustained writes during rebuild and commit-record convergence after a primary publish; (5) direct/session — the product-level leader switch inside “receipts verified, range not committed”. Cross-host, physical power loss, 24h retention and formal performance stay OPEN.
2026-12-09 Next: the hold-aware product lane is now wired — `authority.serving_drain.begin_under_migration` resolves the applied fence/operation/evidence on the contacted leader, `compactfs server drain begin --migration-id --token` requires both flags, refusals map to `conflict` without a drain, and the real weighted Authority + RPC/CLI E2E passes (`-count=3` 4.690s/0.658s, race 2.788s/1.383s). Next independent step: the real three-process supervisor drill — fenced begin → stop/restart from the same root → status through the replacement → rollback/clear the hold → exact End → reactivation/write/read. Keep the ordinary active-leader lane, exact End semantics, and no caller-supplied evidence; started-rollback composition, >3-member choreography, follower forwarding, cross-host, physical power loss, 24h retention and formal performance stay OPEN.
2026-12-09 Next: concurrent prepared-create admission is closed scoped — 8 writer 97.28/102.3 files/s vs 83.99/87.16 and 32 writer 95.09/97.24 vs 84.89 on the same three-voter/RF3 fixture, with `proposals/file` 3.006 and `meta-syncs/file` 3.000 unchanged. The remaining write-path limit is three Authority ranges per file plus per-command journal/Apply/Sync. Next independent step on this track: collapse create+lease into fewer ranges (fuse begin+prepare) or thread planned domain state so shared-domain callers may merge, both with a crash-prefix/restart-replay proof; never turn off Sync. Then continue with the HashiCorp production switch/lifecycle, started-rollback real lifecycle, RAID/EC online fault during rebuild, and direct/session gates. Cross-host, physical power loss, 24h retention and formal performance stay OPEN.
2026-12-09 Next: both engines' real netns/iptables majority-loss gates are re-verified at HEAD `570b006f` — follower isolation keeps a committing majority and heals, two-follower isolation drives the leader to `Active=false` and refuses the write (the iptables gate also proves the cut is unchanged), the healed majority elects a higher-term leader, and the reconnected old leader is a follower that rejects stale writes. Next independent step on the rollout track: the real dynamic membership change (add/remove a third Meta member) with engine identity, journal/snapshot paths and the same isolation gate re-run; then external-supervisor drain/restart choreography. On the write-path track, the measured bottleneck is `Namespace.mutationMu` serializing prepare→publish (group commit coalesced nothing at 8 writers); next is per-name/inode prepared reservations with Authority CAS conflict retry. Keep cross-host, physical power loss, 24h retention and formal performance OPEN.
2026-12-09 Next: the weighted group-commit A/B is a recorded negative — 8 concurrent scalar writers stay at 3.006 proposals/file with or without coalescing because `Namespace.mutationMu` serializes the whole prepare→publish window (`fs/meta/prepared_create.go`) and per-command journal/Apply/Sync still dominate (3 syncs/file). Next independent step on this track: replace the global namespace mutation reservation for new-file creates with per-name/inode prepared reservations whose conflicts are resolved by the Authority CAS at publish (with crash/replay and duplicate-name tests), then rerun the 8/32-writer matrix. Do not relax Sync/RF3/confirmation; keep HashiCorp wiring, cross-host, power loss and formal performance OPEN.
2026-12-09 Next: the weighted Authority now has an opt-in cross-caller group committer (`EnableGroupCommit` + `transactBatchMany`) proven on the real two-voter RPC fixture: one proposal, per-caller sequences/results, failure isolation and queued-cancel semantics. Next independent step: wire it into `cmd/server` for the weighted Meta generation (explicit flag/config, default documented) and rerun the 8-writer scalar/K=8 attribution plus throughput A/B on disk4, keeping per-caller confirmation and per-command Sync. Then decide the HashiCorp-engine analogue (its range path must not be emulated), and keep cross-host, power loss, 24h retention and formal performance OPEN.
2026-12-09 Next: the started-rollback × serving-drain composition is now recorded as a product boundary (migration hold retires activation, so `drain begin` cannot follow `owner_drained`; the hold is the stronger barrier). Remaining started-rollback work is >3-member choreography and a unified fence/hold drain protocol, not a test-side drain-before-stop. Next implementation priorities: (1) write-path scalar control reduction or cross-writer group commit with a committed/Pending crash-prefix proof (no Sync/confirmation relaxation); (2) real network majority-loss drills on both engines with real veth/netns or port DROP; (3) physical RAID/EC EIO/hot-swap combined with rebuild. Keep cross-host, physical power loss, 24h retention and formal performance OPEN.
2026-12-09 Next: HashiCorp serving-drain three-process lifecycle is closed (weighted and HashiCorp engines), including both legal post-failover elections. Next independent steps, in priority order: (1) started-rollback real lifecycle beyond the existing scoped evidence — multi-member operator drain/restart with the product CLI and no simulated partition; (2) real network majority-loss drills on both engines using veth/netns or port-level iptables DROP with real processes (no in-process fake transport); (3) write-path group commit/command fusion that preserves per-caller confirmation, Sync and crash-prefix semantics; (4) RAID/EC online fault plus writes during rebuild. Keep follower drain forwarding, cross-host, physical power loss, 24h retention and formal performance OPEN. Do not cherry-pick `/root/compactfs-authority-engine2`.
2026-12-09 Next: the weighted same-host three-process serving-drain lifecycle is now closed, including drained-leader self-release. The next independent step is the HashiCorp production hand-off: (a) replay the same begin → leader kill → same-root restart → replacement status → second kill → drained leader refusal → exact End → re-activation timeline on the real three-process HashiCorp engine serving cluster (the control record already reaches its FSM), and (b) turn the fixture into an external supervisor/operator drill where a manager process performs the stop/restart rather than the test. Keep the leader-self-only Begin boundary; follower forwarding stays an explicit refusal until an owner-barrier forwarding protocol exists. Then proceed to real veth/netns + iptables majority-loss and partition drills for both engines, the write-path command fusion/group commit, RAID/EC online fault during rebuild, and the remaining direct/session gates. Cross-host, physical power loss, 24h retention and formal performance stay OPEN; do not let a loopback multi-process result stand in for them.

2026-12-09 Next: W6 product lifecycle now has `server drain begin|status|end`, owner-barrier evidence, generation `EBUSY`, restart refusal and exact End. Next independent step: a real same-host three-process external-supervisor drill: begin on the serving leader, stop/restart that process from the same root, prove Files stays unpublished and health 503, read status through the replacement, clear the exact record, then prove the original member re-activates and a write/read succeeds. Keep the leader-self-only boundary: follower begin without an owner barrier must remain an explicit refusal. Then return to HashiCorp production hand-off/started-rollback, write-path command fusion, RAID/EC physical fault windows and remaining direct/session gates. Cross-host, power loss, 24h retention and formal performance stay OPEN.


2026-12-09 Next: the real iptables/netns re-election path is now healthy: `activateMetaPlacementIdentity` installs the new generation's placement admission before `BindAuthorityIdentity`, and failed activations back off one second. Use this as the base for the production switch: (a) operator/supervisor drain that stops serving, keeps the exact durable fence/hold, and reopens through the product CLI; (b) a real dynamic membership change (add/remove a third Meta member) with engine identity and snapshot paths; (c) started-rollback end-to-end with >3 members; then write-path create+lease fusion and RAID/EC online fault during rebuild. Re-run the netns gate (`-count=3`) before and after each step. Same-host only; cross-host, power loss, 24h retention and formal performance remain OPEN.

2026-12-09 Next: W5 is closed at same-host three-process scope (fence + leader change + real online GC deleting the crash orphan). The next priority is the HashiCorp production switch: (a) a real operator/supervisor drain that stops serving, keeps the exact durable fence/hold, and reopens through the product CLI; (b) a real dynamic membership change (add/remove a third Meta member) with the engine identity and snapshot paths; (c) the started-rollback end-to-end with >3 members. Do not use loopback to claim cross-host or power loss; inspect `/root/compactfs-authority-engine2` before touching any HashiCorp engine wiring. After that: write-path create+lease fusion (fewer proposals per file, preserving per-caller confirmation and Sync), then RAID/EC online fault during rebuild. Keep cross-host, power loss, 24h retention and formal performance OPEN.

2026-12-09 Next: W5 — compose the publish-before-commit orphan child (`direct.begin` → RF3 upload → `direct.publish`, no namespace mapping, killed before commit) with the real replicated deletion fence and real `Store.GC`: start the netns/HashiCorp three-process gate **with** `--maintenance-gc`, let the leader's online GC begin the fence and sweep, and prove the orphan RF3 object and descriptor disappear from all three Data roots while every committed mapping still reads back. Inspect `cmd/server/hashicorp_network_netns_linux_test.go`, `hashicorp_paused_writer_linux_test.go`, `assertHashiCorpOrphanRetained` and the Data retention flags before changing that test; the current netns test deliberately starts without online GC and asserts the orphan is retained, so it is the honest negative to pair with the new positive. Keep cross-host, power loss, 24h retention and formal performance OPEN.

2026-12-09 Next: the `--maintenance-gc` startup gate is open only with a replicated Authority scope. Now run the real three-process Meta partition: leader's GC begins the fence, another Meta cannot publish (definite EBUSY), the old leader recovers with the same applied fence, the operator inspects/ends the exact pair if the sweep failed, and writes resume. Then compose the publish-before-commit orphan child to prove the orphan RF3 object/descriptor is removed while committed mappings survive. Keep cross-host, power loss, 24h retention and formal performance OPEN.

2026-12-09 Next: W4b — remove the `--maintenance-gc` startup refusal and run a real three-process Meta partition: leader begins the fence, another Meta cannot publish, the old leader recovers with the same applied fence, the operator uses `server deletion-fence status`/`end` for the exact pair, and writes resume. Compose with the publish-before-commit orphan child from `docs/direct-session-crash-leader-change-20261209.md` to prove the orphan RF3 object/descriptor is removed while committed mappings survive. Keep cross-host, power loss, 24h retention and formal performance OPEN.

2026-12-09 Next: W4b of the deletion fence — add an authenticated product command to inspect and explicitly end the exact durable fence (no TTL/auto-clear), then remove the `--maintenance-gc` startup refusal and run a real three-process Meta partition: leader begins the fence, another Meta cannot publish, the old leader recovers with the same fence state, the sweep ends the exact fence, and writes resume. Composed with the publish-before-commit orphan child from `docs/direct-session-crash-leader-change-20261209.md`, prove the orphan RF3 object/descriptor is removed while committed mappings survive. Keep cross-host, physical power loss, 24h retention and formal performance OPEN.

2026-12-09 Next: W2 of the deletion fence — teach CPFSAIM1 (v4) and CPFSAUS1 (v5) to carry the optional deletion-fence record, keep v1-v3/v1-v4 readable, reject fields without the version bump, and remove the snapshot-capture refusal only after round-trip plus restore tests prove a follower cannot lose an active fence. Then W3: `metaServiceGeneration.Admit` checks the replicated fence inside the Transact prepare. Only after both may `Store.GC` begin/end the fence and `--maintenance-gc` open.

2026-12-09 Plan: execute [multiwriter-execution-plan-20261209.md](../docs/multiwriter-execution-plan-20261209.md). W1 first: the Authority deletion-fence control record (begin/end, epoch, owner activation, versioned bucket state) plus W2 snapshot versions, without opening `--maintenance-gc`; then W3 `metaServiceGeneration.Admit` checks the replicated fence at the Transact prepare point; then W4 `Store.GC` Freeze begins/ends the replicated fence around the local Quiesce and the startup refusal is removed only after the real three-process partition gate passes. W5 re-runs the publish-before-commit orphan sweep; W6 operator drain; W7 write-path fusion; W8 dynamic membership.

2026-12-09 Next: write-path attribution now shows scalar 3.06 proposals / 5.06 commands / 8.06 Authority Tx per file versus K=8 0.38 / 2.38 / 2.76, because journal and `DomainApplied` stay per command. Implement the first safe reduction: fuse the scalar create+lease range with begin+prepare only after proving the descriptor/plan does not depend on an already-Applied namespace. Then design cross-writer proposal group commit where every caller still waits for its own entries to commit and apply. Do not coalesce per-entry applied state without a committed/Pending crash-prefix proof, and never trade Sync or the confirmation boundary for throughput.

2026-12-09 Next: the direct/session crash×real-leader-change timeline is closed scoped; its online orphan sweep is blocked by the intentional `--maintenance-gc` gate. Design one replicated deletion fence so the publication freeze and delete decision live in the Raft log and every writer observes the same epoch, then compose it with the existing crash helper and real three-process leader change. Keep the offline `Store.GC` evidence and do not unlink bytes out of band. After that, batch lease/placement prepare preserving per-file fence/epoch/CAS, then physical RAID/EC EIO/hot-swap/long-steady. Cross-host, power loss, 24h retention and formal performance stay OPEN.

2026-12-09 Next: use the explicit retention windows in the combined real three-Meta leader-change × publish-before-commit child crash × replacement-leader fence × real maintenance GC test. The short values are test-only; production defaults and 24h retention qualification remain unchanged.

2026-12-09 Next: RAID/EC current-HEAD eight-layout requalification is closed at `ec2981a3`. Continue with the single direct/session composition: real three-Meta Raft leader change × publish-before-commit child crash × test-only short retention × replacement-leader fence × real `Store.GC`, then batch lease/placement prepare with per-file fence/epoch/CAS and crash determinism, then physical RAID/EC EIO/hot-swap/long-steady. Do not infer cross-host or power-loss qualification.

2026-12-09 Next: execute [multiwriter-five-track-review-e8cfcf52-20261209.md](../docs/multiwriter-five-track-review-e8cfcf52-20261209.md). Priority 1 is the single direct/session composition: real three-Meta Raft leader change × publish-before-commit child crash × test-only short retention/GC × real `Store.GC`, proving the replacement leader fences the old writer and sweeps the orphan while committed mappings survive. Priority 2 is a batch lease/placement prepare protocol design that preserves per-file fence/epoch/CAS, crash determinism, RF3/Sync and namespace/placement atomicity; do not merge a relaxating shortcut. Then physical RAID/EC EIO/hot-swap/long-steady, then production supervisor drain/dynamic membership/cross-host/power-loss/24h/formal performance. Do not shorten production TTLs or call loopback cross-host.

2026-12-09 Next: RAID/EC tolerant rebuild with explicit `UnavailableMembers` is now closed scoped: declared members are skipped, pending repairs persist and converge behind the cursor, tombstones included, and undeclared errors still fail closed. Next: direct/session real Raft leader-change × publish-before-commit crash × test-TTL GC × real `Store.GC`; then batch-prepare protocol preserving lease/CAS and confirmation; then HashiCorp production supervisor drain/membership/cross-host/power-loss/24h/formal performance. Do not shorten production TTLs or call loopback cross-host.

2026-12-09 Next: RAID/EC rebuild sidecar v2 format is committed-scoped; implement EC tolerant rebuild in a separate commit. Only explicitly declared `UnavailableMembers` may be skipped for record/part writes and recorded as `pending_repairs`; any other error remains fail closed; resumed state must keep the same policy and converge once the member returns. Do not open default degraded writes or change Sync/RF3/confirmation. Then direct/session leader-change×publish-crash×test-TTL GC, then batch-prepare design, then production supervisor drain/membership/cross-host/power-loss/24h/formal performance.

2026-12-09 Next: execute [multiwriter-five-track-review-6096181f-20261209.md](../docs/multiwriter-five-track-review-6096181f-20261209.md). First: versioned RAID/EC rebuild sidecar v2 with explicit operator-declared unavailable members and pending repair evidence, preserving v1 reads and migration/rejection tests. Second: EC tolerant rebuild that only skips declared members and fails closed on any other EIO, with recovery convergence. Third: direct/session leader-change×publish-crash×test-TTL GC. Fourth: batch-prepare protocol only if lease/CAS and confirmation boundaries stay intact. Keep production supervisor drain, cross-host, power loss, 24h retention and formal performance OPEN.

2026-12-09 Next: persistent Tx attribution is now closed scoped: K=8 amortizes Raft ~7.9x but Authority only ~2.9x and placement not at all, because the begin/prepare plan remains per file. Next on this track: design a batch prepare protocol that preserves lease/CAS and crash semantics before changing any confirmation path; then rerun 8/32-writer attribution. Do not add sleeps, widen bbolt windows, or relax Sync/RF3. Direct/session leader-change×crash×test-TTL GC, RAID/EC tolerant rebuild v2, production supervisor drain, cross-host, power loss, 24h retention and formal performance remain OPEN.

2026-12-09 Next: the started three-member target's root-set rollback negative now runs through the real product CLI and fails before quarantine with durable evidence unchanged. Next on this track: direct/session real Raft leader-change × publish-before-commit crash × test-TTL GC × real `Store.GC`. Keep production supervisor drain, dynamic membership/removal, cross-host, physical power loss, 24h retention and formal performance OPEN. Do not shorten production TTLs or claim loopback as cross-host. Do not cherry-pick `/root/compactfs-authority-engine2`.

2026-12-09 Next: started-group restart/rejoin and membership-set removal are now closed scoped on the real three-process seeded target. Next on this track: run the same started-target negative through the product `server migration-authority` / root-set rollback CLI (no library-only substitute), then direct/session leader-change × publish-before-commit crash × test-TTL GC. Keep production supervisor drain, cross-host, physical power loss, 24h retention and formal performance OPEN. Do not cherry-pick `/root/compactfs-authority-engine2`.

2026-12-09 Next: execute [multiwriter-five-track-review-4fb98462-20261209.md](../docs/multiwriter-five-track-review-4fb98462-20261209.md). First commit: real three-process started HashiCorp group stops one follower, restarts the same identity from its durable root, proves the post-cut entry is applied, then proves a reduced static membership fails before Raft bind. Second: the same started-target negative through the product rollback CLI. Third: real leader-change × publish-before-commit crash × test-TTL GC. Fourth: versioned RAID/EC tolerant rebuild with explicit unavailable members. Fifth: placement.db/raft.db commit attribution before any >64-plan policy. Keep cross-host, power loss, production drain, 24h retention and formal performance OPEN. Do not cherry-pick /root/compactfs-authority-engine2.
2026-12-08 Next: the started three-member target now proves every member refuses the legacy offline rollback (no split quarantine) while a never-started prepared destination still rolls back. Remaining on this track: (1) member restart/rejoin and node-removal semantics for a started group; (2) the same negative drill through the product `server migration-authority rollback` CLI on a three-member root set; (3) production operator drain, cross-host and physical power loss stay OPEN. Do not reuse the legacy rollback for any destination that has a durable raft store.

2026-12-08 Next: the product partial-marker crash window is now covered (one marker, two serving targets, resume without redial, second crash pre-proof, offline rebuild). Remaining on the started-rollback track: (1) multi-member rollback of an already-started HashiCorp target must fail closed as a real three-member process drill (no quarantine, destination Authority root intact) — the single-node version exists; (2) production operator/supervisor drain; (3) cross-host and physical power loss stay OPEN. Do not convert the injected test-side endpoint hold into a partition claim.

2026-12-08 Next: the recorded hashicorpraft three-member port flake is fixed scoped by whole-setup retry; other `testTCPAddr` callers keep the tiny probe-to-bind window. Next infra step only if it recurs: hold a listener or inject a bind factory, not a longer sleep. Continue the five-track queue unchanged.

2026-12-08 Next: rebuild-window degraded reads are closed scoped for raid5 and ec with one lost member; the recorded limit is that EC's second missing member still stops rebuild (resumable). Next on this track: (1) make repair tolerate in-redundancy unreadable members (skip/reconstruct without writing to the missing path) with explicit owner/lock semantics and tests; (2) degraded-write opt-in design; (3) physical EIO/short/torn write/hot-swap and retention rehearsal. Keep degraded writes rejected by default.

2026-12-08 Next: production-plan admission is now closed scoped — `direct.begin_prepare_batch` reserves the whole K-item batch against `MaxPlans=64`, waits only under the request context, and first writes adopt their create-with-lease cleanup permit (no `MaxPlans+1`). 8 concurrent K=8 batches are fully admitted; see `docs/writepath-batch-admission-20261208.md`. Next on this track: (1) attribution for placement.db/raft.db (not just leader native/meta); (2) decide whether >64 live plans needs an explicit bounded queue/capacity policy instead of ctx-bounded refusal, without TTL or Sync relaxation; (3) 32×K=8 has no throughput claim and stays OPEN; (4) cross-host and formal performance stay OPEN.

2026-12-08 Next: definite Data capacity refusals are now retried inside placement (10 bounded jittered attempts, identical upload/attempt identity). Next on the matrix: run 8-writer K=8 with fixture capacity raised only where documented; 32-writer K=8 still exceeds the fixture's per-request budget (`context deadline exceeded`) and stays OPEN with client admission/queueing. Do not retry any 503 other than the exact `ErrBusy` pre-admission refusal.

2026-12-08 Next: execute `docs/multiwriter-five-track-plan-a13de0da-20261208.md`. Order: (1) 8/32 concurrent writer × K=8 batch matrix on the disk4 fixture, with only read-only counters; (2) concurrent degraded reads during a live background rebuild for raid5/ec; (3) product partial-marker crash window in started-rollback; (4) multi-member rollback negative for an already-started HashiCorp target; (5) real Raft leader-change × publish-before-commit crash × test-TTL GC. Production supervisor drain, 24h retention, physical EIO/hot-swap, cross-host and power loss stay OPEN; do not shorten production defaults.

2026-12-08 Next: concurrent degraded reads are closed scoped on real Local for raid5 and ec; `Stat` intentionally stays fail closed while redundancy is incomplete. Next on this track: (1) combine degraded reads with an active background rebuild and measure read latency/throughput; (2) decide whether degraded write can be an explicit opt-in without weakening the default fail-closed acknowledgement; (3) physical EIO/short/torn write/hot-swap and retention rehearsal. Cross-host and power loss stay OPEN.

2026-12-08 Next: batch commit attribution is closed scoped. The leader native/meta engine performs exactly 2 commits + 3 syncs per 8-file batch versus 2+3 per scalar file, and the batch lane is 2.728x faster. Next: (1) extend the counter to placement.db/raft.db so the remaining write-path commits are attributed end to end; (2) run K=8 at 8/32 concurrent writers to see whether the per-writer mapping commit remains arrival-order bound; (3) keep Sync/RF3/Lease untouched and never claim formal performance from this loopback fixture.

2026-12-08 Next: execute the review order at HEAD `d61bfea4` (`docs/multiwriter-five-track-review-d61bfea4-20261208.md`): (1) add a read-only bbolt commit diagnostic and run K=1/K=8 plus 8/32-writer batch matrices; (2) partial commit record with an unreadable member and concurrent degraded reads; (3) product leader-change × publish-before-commit crash × retention × GC; (4) real external drain, product partial-marker window and multi-member rollback drill. Cross-host, physical power loss and formal performance stay externally blocked and must not be simulated.

2026-12-08 Next: partial commit-record replication now has real-Local evidence across seven layouts: one missing record fails `Stat` closed, then converges on the next `Stat` after the fault clears, and an identical immutable retry is `ErrExists`. Next on this track: (1) partial record plus a member that is unreadable (not just unable to publish) and concurrent degraded reads; (2) production 10-minute/24-hour retention rehearsal without shortened defaults; (3) physical EIO, short/torn write and hot-swap. Keep degraded writes rejected by default; cross-host and power loss stay OPEN.

2026-12-08 Next: the whole-file batch lane now has a matched A/B against scalar on the same fixture: 2.83x per-file throughput with every result asserted `combined`/`durable_closed`, and no Sync/RF3 change. Next on this track: (1) instrument real bbolt `meta.db`/`index.db` commit counts per object for K=1 vs K=8, separating Raft/native commits from the namespace mapping commit; (2) extend the batch matrix to 8/32 concurrent writers to see whether arrival-order mapping commits remain; (3) keep formal cross-host/power-loss performance OPEN and never use this loopback fixture as qualification.

2026-12-08 Next: write-path grouping attribution is closed scoped. Synchronous `Update` already merges 640 concurrent callers into 61–69 bbolt commits (0.095–0.108/write), so the matrix's ~1.09 meta commit/write is arrival-order bound and no sync delay/window widening is justified. Next on this track: (1) matched A/B of the existing batch lane (`CreateDataWriteCloseBatch`, combined `direct.publish_commit`) against the scalar lane, reporting commits/object and throughput with identical payloads; (2) attribute the remaining scalar floor only if a batch-lane result shows an unexpected mapping commit; (3) keep Sync/RF3/Lease untouched. Same-host only; cross-host and formal performance stay OPEN.

2026-12-08 Next: RAID5 rebuild now fails closed and resumes when two more members are lost during an active replacement rebuild. The test detaches member trees behind regular files so `Local` cannot recreate them, asserts `ErrArrayUnavailable` with the previous cursor and `failed` state, then restores the trees and completes the same state directory with a bounded redo and full readback. Next on this track: (1) member loss during a concurrent degraded read (not just repair); (2) commit-record replication that fails after the primary publish needs an automatic convergence/rollback policy instead of fail-closed reads plus manual `Repair`; (3) sustained-write throughput/latency during a real disk rebuild, then physical hot-swap/EIO/torn write. Degraded writes stay rejected by default; cross-host and power loss stay OPEN.

2026-12-08 Next: started-rollback now recovers a real coordinator SIGKILL at `owner_drained` after all three target-stop RPCs stopped their Meta processes, by reading the identical fence from every stopped HashiCorp target root and rebuilding completions/inventory/proof without reopening the weighted source bbolt; the same run reaches control copies, three control-only processes, proof-bound quarantine and `closed` (PASS 11.18s). Next on this track: (1) the crash window before any target-owned stopped marker exists (no stop proof at all, must fail closed or restart targets); (2) a production operator drain that is not the fixture's owned-process stop; (3) repeat with one target failing to publish its marker and with two coordinator crashes back-to-back. Cross-host, power loss and formal performance stay OPEN.

2026-12-08 Next: direct/session publish-before-commit crash is now composed with replacement-instance reopen and physical GC. A real child process publishes one RF3 object, writes the exact lease/session/handle witness, and SIGKILLs itself; the parent reopens the same placement/meta/real-Local Data trees, rejects the old lease with `ESTALE`, and after short TTLs a real `Store.GC` deletes the orphan placement, three objects and the descriptor while the committed baseline survives. Next on this track: run this sweep behind a real three-Meta Raft leader change (the target lane already proves fencing; the GC composition still needs one process) and a production-length retention rehearsal without shortening defaults. Cross-host and power loss stay OPEN.

2026-12-08 Next: RAID/EC rebuild-window sustained writes are CLOSED scoped on real Local members. `TestArrayRealLocalWritesDuringRebuild` replaces a member tree, waits for the rebuild to initialize its superblock, then runs four writers over 12 new keys while the remaining rebuild proceeds; all writes and seed objects read back, also after reopen. The test exposed and fixed a false-busy bug: the 256-slot in-process mutation stripe could collide across unrelated keys and return `ErrArrayBusy`; `beginMutation` now trusts that error only when the exact persistent owner marker exists and otherwise waits for the unrelated stripe holder. Next on this track: commit-record replication that fails after the primary publish needs an explicit convergence/rollback policy (today reads fail closed and `Repair` is manual), then degraded-write product semantics. Keep degraded writes rejected by default; physical hot-swap/torn-write/cross-host/power-loss stay OPEN.

2026-12-08 Next: RAID/EC partial-part-upload EIO is CLOSED scoped on real Local members: after `width-1` sibling parts land, injecting EIO on the last member leaves no commit record on any selected member and `Stat`/`Get` stay not-found; retrying the same `PutImmutable` reuses/validates the parts and reads back. Next on this track: a true partial commit-record replication window through a real member engine (no record rollback policy exists today beyond fail-closed reads and explicit `Repair`), then rebuild-window sustained writes with real member recovery, then degraded-write product semantics. Keep degraded writes rejected by default; physical hot-swap/torn-write/cross-host/power-loss stay OPEN.

2026-12-08 Next: write path has one less redundant fdatasync per idle snapshot barrier (counts 63–64 → 36–37 per 25 writes), with no latency claim on this host. Next on this track: attribute the remaining ≈1.4 meta fdatasync/write (one mapping commit plus setup) before touching bbolt batching; then run the prepared/batch lane through a replica-engine fixture, since that lane still lacks a matched A/B. Keep Sync, RF3 and Lease/Fencing untouched.

2026-12-08 Next: the real served target now survives a serving-leader SIGKILL (`-count=2` PASS, 11.18s each): old token fenced before expiry, old handle/lease rejected with `EBADF`, fresh commit, killed member restart/catch-up and full readback. Next in this test: (1) bind started-rollback to the same real receipt/target, including crash-at-commit and post-End serving; (2) widen the failover to a Data-member failure during serving/rebuild-window writes; (3) then the parallel write-path `ExternalVersion` A/B and RAID/EC EIO tracks. Keep the loopback boundary: never claim cross-host, power loss or formal performance; the owned-Data quiesce remains a fixture window.

2026-12-08 Next: the real captured target now serves (`-count=2` PASS 8.41s/8.65s): whole-transition proof, verified serving release, pre-cut readback and post-cut write all pass. Next in this same test: (1) keep an old direct writer/handle open, SIGKILL the serving leader, wait for one replacement leader at a higher term, assert the old writer is rejected (`EBADF`/leadership/generation refusal), restart the killed member and verify catch-up plus readback of both files; (2) then bind started-rollback to this real receipt/target with crash-at-commit and post-End serving checks; (3) keep write-path `ExternalVersion` reuse A/B and RAID/EC EIO/rebuild writes as the parallel tracks. Do not extend the Data quiesce window into a product drain claim. Same-host only; never claim cross-host, power loss or formal performance.

2026-12-08 Next: the real captured target now activates (PASS 7.56s) while business stays held. Next in this test: (1) publish the serving release plan/authorization (real transition proof, not a fixture if possible) and observe `/healthz` 200 plus business admission; (2) read back a migrated pre-cut namespace entry and write/read a post-cut file; (3) `SIGKILL` the serving leader, assert one replacement leader, old-writer rejection and convergent readback. Keep started-rollback as the closed regression; write-path `ExternalVersion` reuse and RAID/EC fault injection remain parallel tracks. Same-host only; never claim cross-host, power loss or formal performance.

2026-12-08 Next: the five-track review/plan is recorded in `docs/multiwriter-five-track-plan-6b70b4fc-20261208.md`. Execute in order: (1) activation transition/complete/release on the real-source held target, then three Data processes, pre-cut namespace readback and post-cut write; (2) leader SIGKILL/replacement and old-writer rejection on that same target; (3) bind started-rollback to the real receipt/target; (4) write-path `ExternalVersion` reuse with byte-identical version A/B; (5) RAID/EC EIO fault injection plus rebuild-window writes; (6) direct/session crash×leader-change orphan sweep. Cross-host, power loss and formal performance remain OPEN.

2026-12-08 Next: the real captured source now starts a three-member held HashiCorp target (PASS 7.68s, term 2) with seed/restore/hold/native materialization and non-serving assertions. Next, in this exact test: (1) run activation transition + activation complete + release, start three target Data processes, read back a pre-cut namespace marker and perform a post-cut write; (2) kill the serving leader and assert a single replacement leader, fenced old writer and continued readback; (3) keep started-rollback as the closed regression, and keep write-path meta-commit attribution plus RAID/EC degrade/rebuild windows as parallel tracks. Same-host only; never claim cross-host, physical power loss or formal performance from loopback evidence.

2026-12-08 Next: the real three-process weighted source chain now reaches a canonical conversion receipt from the actual capture and stopped artifacts. Next, extend this exact test through `migration-authority-seed prepare|sidecar`, `migration-authority-first-start`, and three real HashiCorp Meta + RF2/RF3 Data processes; assert pre-cut readback, post-cut write, one stable leader, leader SIGKILL/replacement and old-writer rejection. Keep started-rollback as a closed regression, and keep write-path meta-commit attribution plus RAID/EC degraded-write/rebuild windows as the parallel engineering tracks. Same-host only; never claim cross-host, physical power loss or formal performance from loopback evidence.

2026-12-08 Next: the live native-preview fence now closes the ordering gap at same-host three-process scope: the preview runs inside `Files.Quiesce`, the fence records that computed ID, and the stopped Authority/native plans reproduce it byte-for-byte. Next, in priority order: (1) continue this exact chain with the real conversion receipt, `migration-authority-seed prepare|sidecar`, `migration-authority-first-start`, and three real HashiCorp Meta + RF2/RF3 Data processes; assert pre-cut readback, post-cut write, one leader, leader SIGKILL/replacement and old-writer rejection, labelled same-host only; (2) started-rollback full lifecycle is closed scoped, so keep it as regression and move to production operator-drain and multi-failure boundaries rather than redoing it; (3) write-path meta-commit attribution and RAID/EC degraded-write/rebuild windows remain the parallel engineering tracks. Never claim cross-host, physical power loss or formal performance from loopback evidence.

2026-12-08 Next: conversion now has both a write path (`plan`) and a read-only pre-seed gate (`inspect`). The remaining A3 blocker is structural, not a missing command: the receipt must bind the fence's native ID, the fence can only be installed by a live Authority, and native planning requires the DB stopped/locked. Next step is a real design+test for that ordering (candidate: fence+hold records a precomputed native ID obtained from a quiesced read-only hash pass, followed by a controlled native close and an equality check at plan/seed). Only after that can the real three-process capture→plan→conversion→seed→serving chain be assembled honestly.

2026-12-08 Next: both offline conversion inputs are now product CLIs (`server migration-native plan`, `server migration-authority-conversion plan`). Next in priority order: (1) resolve the ordering gap in a real design/test — the fence must record the native plan ID, but native planning needs the native DB released while the fence install needs a live Authority; likely sequence is quiesce/fence+hold with a precomputed native ID, controlled native close, final plan equality check, then seed/first-start; (2) then extend the real three-process source test through seed and three HashiCorp Meta + Data serving with pre-cut readback, post-cut write, leader SIGKILL/replacement and old-writer rejection, labelled same-host only; (3) keep RAID/EC online-failure, direct/session crash×leader-change and write-path meta-commit attribution moving. Never claim cross-host, power loss or formal performance from loopback evidence.

2026-12-08 Next: the offline conversion boundary is productized (`server migration-authority-conversion plan`). Next step in priority order: (1) extend the real three-process weighted source capture test through operator stop → native plan → conversion → `migration-authority-seed prepare|sidecar` → `migration-authority-first-start` → three real HashiCorp Meta + three RF2/RF3 Data, asserting pre-cut readback, post-cut write, single leader, leader SIGKILL/replacement and old-writer rejection on the same host, labelled same-host only; (2) document/implement the production ordering where the native plan ID exists before the fence is installed while native DBs are stopped (today the two requirements conflict); (3) keep started-rollback, RAID/EC online-failure and direct/session crash×leader-change timelines moving; do not claim cross-host, power loss or formal performance.

2026-12-08 Next: the 1/8/32-writer bbolt matrix is done (`docs/writepath-writer-matrix-20261208.md`): placement merges to ~0.58 commits/write at 32 writers, namespace mapping stays ~1.09/write. Do not widen the batch window (ack path); next write-path target is the meta-side extra commits (lease/watermark/extra Update) with before/after SIGKILL readback. In parallel priority: HashiCorp A3 remains the top feature gap — the product still lacks the offline step that turns a real `capture-source` evidence (plus capture-init-effects/capture-member native domains) into a conversion receipt/seed/restore consumed by three real HashiCorp processes; then direct/session crash×orphan composition. Same-host only; cross-host, power loss and formal performance stay OPEN.
2026-12-08 Next: rebuild SIGKILL is now CLOSED scoped — real child `SIGKILL` left a per-object owner marker; next run failed closed at that key with `ErrArrayBusy`, kept the previous durable cursor/started_at, and only product `lock inspect` + conditional `lock remove --fingerprint` allowed resuming to 162/162. Next, in priority order: (1) wire an operator/Data-maintenance trigger for rebuild without a global lock or bypassing per-object owner markers; (2) HashiCorp A3 — real product weighted source `capture-source` → fence → offline native/authority plan → target seed/restore → three-process HashiCorp consumer (prepared roots alone are not enough); (3) direct/session crash+leader-change × physical orphan sweep in one timeline; (4) write-path matched 1/8/32-writer matrix before touching bbolt batch windows. Physical hot-swap, torn write, member loss during rebuild, degraded writes, cross-host, power loss and formal performance stay OPEN.
2026-12-08 Next: the online rebuild kernel/CLI is now in place (external v1 state, cursor resume, original per-object Repair, RAID0 refusal, real RAID5 CLI with serving storage open). Next: (1) add a real child-process SIGKILL-at-rebuild-boundary regression — the sidecar is fsynced after each key, so the expected window is one idempotent redo, not a new format; (2) wire an operator/Data-maintenance trigger so rebuild can start without a manual CLI (do not add a global lock or bypass per-object owner markers); (3) keep the HashiCorp A3 line moving: real product weighted source → capture → fence → offline native/authority plan → three-process HashiCorp consumer (prepared roots alone are not enough; the existing first-start seed/restore chain is required). Physical hot-swap, torn write, member loss during rebuild, degraded writes, cross-host and power loss stay OPEN.

2026-12-08 Next: 已启动 HashiCorp 目标的离线 rollback fail-closed 已补库级证据。接下来回到生产转换主线：把真实 product weighted capture/stopped roots 变为 target manifest/receipt/seed，并启动三进程 hashicorp-raft 验证 serving 读回与 leader SIGKILL；不要用单节点 fixture 代替三进程结论。

2026-12-08 Next: bbolt 归因已记录——单写 4 KiB 的 `meta.db`/`index.db` 各约 1 次 bbolt 提交（各 2 次 `fdatasync`），`fs/meta/bolt.go Update` 已实现并发 group commit；不要继续找“每次写的第二次提交”，也不要关 Sync。下一步做同一 binary 的 matched 并发 A/B（1/8/32 writers，固定 disk4 隔离目录），记录 commits/fdatasync、p50/p99 与 SIGKILL/重开读回；若确认 batching 有效再改代码。Authority 侧的下一项仍是把真实 product weighted capture/stopped roots 接入三进程 hashicorp-raft 消费。

2026-12-08 Next: the real weighted product drain + three-member offline prepare/rollback drill is closed scoped. Continue the HashiCorp production cutover by feeding the prepared member roots into a real three-process `server meta --consensus-engine=hashicorp-raft` consumer. The missing preconditions are the target manifest, conversion receipt and per-member seed/restore materialization; reuse the first-start materialization helpers instead of hand-writing them. Then prove leader election, a committed readback and leader SIGKILL, followed by the started-rollback chain. Keep same-host scope; production operator supervisor, cross-host, power loss and formal performance remain OPEN. Do not treat the planner call in the drill as a live fence/Stop/Begin rollout.

2026-12-08 Next: direct/session 物理 orphan sweep 已闭合 scoped（三个可用成员的真实认证 inventory/delete，`Deleted=3`）。下一项按复核顺序二选一：(1) 写路径第 2 步——归因 `meta.db`/`index.db` 每次写入各约 2 次 bbolt 提交，先证明持久边界再决定能否合并；(2) RAID/EC 后台 rebuild 状态机（持久进度、重启续跑、重建期间持续写入与写入门禁），不得把前台 Repair 改名冒充。Authority A1–A3 仍在其后。跨机/掉电保持 OPEN。
2026-12-08 Next: 按 `docs/multiwriter-remaining-gap-review-20261208.md` 的顺序推进。第一项是写路径第 2 步：对 `meta.db`/`index.db` 每次写入各约 2 次 bbolt 提交做归因，先证明哪些提交同属一个持久边界，再决定能否合并；保持确认即持久，附 matched A/B 与 SIGKILL/重开读回。第二项是 direct/session 物理 orphan sweep（Data inventory + ProtectionTTL/24h grace）；第三项 RAID/EC 后台 rebuild 状态机；第四项 Authority A1–A3（真实 weighted source drain → 多成员 prepare/rollback 演练 → 三进程 HashiCorp 消费）。跨机/掉电仍为外部阻塞。
2026-12-08 Next: 写路径第一项优化已提交（跨设备 ImportFile 跳过冗余 staging sync，matched A/B -12.4%）。下一步按同法归因：每次写入仍约有 meta.db 与 index.db 各 ~2 次 bbolt 提交（每次提交 2 次 fdatasync），以及每副本一个 descriptor 对象 + 其目录同步。先证明哪些提交是同一逻辑事务被拆开、哪些是独立持久证据，再做保持“确认即持久”的合并；每步要 matched A/B + SIGKILL/重开读回。不要重复 syncfs 候选（已测 +25.3%）。
2026-12-08 Next: orphan placement index 回收已闭合 scoped（`TestDirectOrphanPlacementPrunedByRealGCAfterLeaseDrop`）。下一步二选一：(1) 写路径性能——审计 begin/prepare/publish/commit 的串行 Raft/fsync 次数，做保持“确认即持久”的小步优化，并用三对 matched A/B 加 SIGKILL/耐久性回归；不要重复 syncfs 候选。 (2) RAID/EC 后台 rebuild/degraded-write 窗口。跨机、掉电与物理副本 24h grace 删除继续 OPEN。
2026-12-08 Next: direct/session 同宿主换主门禁已补上（veth-down 与 iptables-DROP 两种真实隔离，旧 begin/commit/publish_commit 全部 EBADF，close 幂等不改 mapping，重连成功）。下一步二选一：(1) 写路径性能——复核每次提交的 `ExternalVersion`/JSON/临时对象，做保持确认即持久的 group commit 或减少版本哈希；任何加速须有三对 matched A/B 与 SIGKILL/耐久性回归。 (2) orphan retention GC——在崩溃换主后证明“已发布未提交对象”被实际删除且不复活，这是 direct/session 唯一剩余取证项。跨机/掉电继续 OPEN。
2026-12-08 Next: direct/session 台账已落在 `docs/direct-session-gate-inventory-20261208.md`。下一步补一条同宿主真实进程用例：old Files leader 被 FenceAll/新 term 取代后，旧 session 的 `direct.begin`、`direct.publish_commit`、`session.close` 全部 fail closed；新 leader 对旧 session id 返回 `EBADF`，重新 open 后成功；同时验证“对象已发布、mapping 未提交”的 orphan 被 lease 过期/abort 回收。只写同宿主进程证据，不能外推跨机/掉电。
2026-12-08 Next: syncfs 负结果与 2×2 producer-only 结果已记录，不再重复这两个候选。下一项代码工作仍是 direct/session 同宿主真实进程门禁：旧 Files leader 被 FenceAll/新 term 取代后，旧 session 的 `direct.begin`、`direct.publish_commit`、`session.close` 在同一条用例里全部 fail closed；新 leader 对旧 session id 返回 `EBADF`，重新 open 后成功；并覆盖“对象已发布、mapping 未提交”的 orphan 回收。参考 `cmd/server/hashicorp_network_process_linux_test.go`。只写同宿主进程证据。

2026-12-08 Next: started-rollback 产品链路现已闭合到 `closed`，下一步按用户优先级推进三件事，一次一个自洽 commit：(1) 写路径性能——先复核当前 benchmark/alloc 数据，优化每次提交的 `ExternalVersion`/JSON/临时对象，任何加速必须保持 version 串与确认即持久边界，不做关 Sync 的吞吐；100 万文件对象上限按“每个独立基准矩阵”计数。(2) RAID/EC 在线故障 + 重建期间写入——已有 dm-error 和成员目录替换证据，继续做真实设备/在线重建窗口的写入门禁与 degraded-write 拒绝/恢复，仍不得宣称物理热插拔或掉电。(3) direct/session 全局门禁剩余项——梳理 direct commit 与 session 路径尚未覆盖的边界并补真实测试。HashiCorp 生产切换仍缺跨物理机 Authority 三节点、migration executor/回滚演练；不要用本机 loopback 冒充。

2026-12-08 Next: the control copies now retain the whole Authority root (manifest v2), so a control-only process can reopen the durable journal/target manifest and resume the exact fence/hold; End and quarantine both bind to `control_root`. Next: write the real product chain test in `cmd/server`: per-member intents via `BuildHashiCorpTargetStopIntent`/`PublishHashiCorpTargetStopIntent`, runtime members with stop requests + `kill`/`tail --pid` hooks, `started-rollback-target-proof`, `started-rollback-control` (source roots via `--hashicorp-authority-destination-dirs`), start three `--authority-control-only` processes on the copies, `started-rollback-quarantine`, then `started-rollback-end` to `closed` — every step as the product ELF on disk4. Keep same-host scope; cross-host, power loss and formal performance stay OPEN.
2026-12-08 Next: quarantine is now control-bound too, so the ordering contradiction is gone (target-proof stops all targets, copies are made, control-only cluster starts, quarantine and End both run on the copied leader). Next: write the real product chain test in `cmd/server`: per-member intents via `BuildHashiCorpTargetStopIntent`/`PublishHashiCorpTargetStopIntent`, runtime members with stop requests + `kill`/`tail --pid` hooks, `started-rollback-target-proof`, `started-rollback-control`, start three `--authority-control-only` processes on the copies, `started-rollback-quarantine`, then `started-rollback-end` to `closed` — every step as the product ELF on disk4. Keep same-host scope; cross-host, power loss and formal performance stay OPEN.


2026-12-08 Next: End is now bound to the copied control cluster (manifest + `control_members`, offline proof/inventory/member binding, single ready-leader resolution with the exact hold; real three-process resolution PASS 3.87s). Next drive the complete product CLI chain on real processes: write the per-member stop intents, run `started-rollback-target-proof` (real target-stop RPC/stopped markers), `started-rollback-control`, `started-rollback-quarantine`, start three `--authority-control-only` processes on the copies, then `started-rollback-end --started-rollback-control-manifest` to `closed`, with every step as the product ELF. Keep same-host scope; cross-host, power loss and formal performance stay OPEN.


2026-12-08 Next: stopped-root copying is now a product step (`started-rollback-control`) with canonical manifest and real-digest verification. Wire it into `started-rollback-end`: accept the control manifest plus an explicit multi-endpoint control runtime (member → `/v1/control` endpoint + admin config), require the manifest's identity/proof/inventory digests to match the retained target proof, resolve the current ready leader from the copied cluster, and execute the exact End there before persisting `closed`. Then drive target-stop RPC/stopped markers→target-proof→control→quarantine→End→`closed` through product processes. Keep same-host scope; cross-host, power loss and formal performance stay OPEN.

2026-12-08 Next: continue the real started-rollback lifecycle from same-root fenced restart. The remaining gap is the production stop→proof→quarantine→End→closed chain, not Authority quorum reachability. Exercise the actual target-stop RPC/stopped marker, `started-rollback-target-proof`, `started-rollback-quarantine`, and checkpoint transitions to `closed` against the restarted fenced quorum; then bind the evidence to the new HEAD and product ELF SHA. Do not promote the parent Run-cancellation rehearsal to a complete CLI lifecycle, cross-host, power-loss or formal-performance result.

2026-12-08 SUPERSEDED DESIGN (not adopted; see newer note above): implement the explicit Meta Authority control-plane mode (`--authority-control-only`) decided in `docs/started-rollback-control-plane-topology-20261208.md`: preflight requires a durable migration fence+hold and rejects serving-related flags; `MetaServer.Run` starts Authority/Raft and serves only `/v1/control`, `/replicaz`, `/healthz` with no native store, placement, Files or writer lease; file RPCs stay unreachable. First commit: flag+preflight+single-process tests (fenced start succeeds and End is reachable; absent fence refuses). Then wire a real three-process control plane into target-proof→quarantine→End. Keep same-host scope; cross-host and power loss stay OPEN.

2026-12-08 Next: the started-rollback prepare→offline owner-proof lane is re-bound to source `cb5a13b0` (PASS 9.85s). The single remaining blocker before the full lifecycle is process layout: design a fixture where target serving members can stop while a separately hosted Authority quorum survives, then drive `started-rollback-target-proof` → `started-rollback-quarantine` → `started-rollback-end` with the real product CLI. Keep same-host scope; do not synthesize proofs or skip inventory. Cross-host, power loss and formal performance stay OPEN.

2026-12-08 Next: the v3 fence+hold+evidence commit boundary now has a real two-process SIGKILL regression (before-command leaves nothing and still allows a fresh install; after-commit recovers byte-identical fence/operation/evidence without starting Raft and accepts an exact retry). Next: (1) finish the real target stop→quarantine→End lifecycle with a non-monolithic Authority/target process layout so the End quorum survives target stop; (2) extend the crash matrix to a multi-voter weighted quorum losing its leader at the same boundary, keeping the single-host scope explicit; (3) physical hot-swap, torn write, partially-uploaded-stripe rollback, cross-host, power loss and formal performance stay OPEN.

2026-12-08 Next: real device IO-error injection is now covered for raid1/5/6/10/50/60/ec (one member on a dm-error ext4 filesystem: fail-closed write with no record, degraded read, independent stripes, fsck/remount/Repair/write/reopen); same-host only and the denial lands before part publication. Next: (1) finish the real target stop→quarantine→End lifecycle with a non-monolithic Authority/target process layout so the End quorum survives target stop; (2) add the SIGKILL-at-commit regression (one before the v3 commit, one after commit but before the response) against the product ELF; (3) keep same-host/loopback scope; physical hot-swap, torn write, partially-uploaded-stripe rollback, cross-host, power loss and formal performance stay OPEN.

2026-12-08 Next: owner evidence is now durable in the same v3 command as the fence and hold, and a retired serving generation resumes it through `metaDurableFenceBegin`. Next: (1) finish the real target stop→quarantine→End lifecycle with a non-monolithic Authority/target process layout so the End quorum survives target stop; (2) add the SIGKILL-at-commit regression (one before the v3 commit, one after commit but before the response) against the product ELF; (3) keep same-host/loopback scope; cross-host, power loss and formal performance stay OPEN.

2026-12-08 Next: fence+hold is now one v2 consensus command, so the durable state can no longer contain a fence without a token. Next: retain the barrier evidence atomically with that command (control record or dedicated durable field, bounded canonical, versioned) so a lost Begin response can be retried without a live serving generation; then add the SIGKILL-at-commit regression that proves the retry path. After that, move to target stop→quarantine→End with a non-monolithic Authority/target layout. Same-host/loopback only until real cross-host evidence exists.

2026-12-08 Next: started-rollback fence+Begin+owner proof now passes the real product ELF prepare on the converted three-Meta target, and the offline `started-rollback-owner-proof` replay validates the retained evidence/checkpoint without a second drain. Next: (1) close the crash window between `InstallMigrationFence` and `BeginMigrationOperation` with one Raft command or fence-aware restart-safe recovery, and add a SIGKILL test at that exact point; (2) cover target stop→quarantine→End with a non-monolithic Authority/target process layout so quorum survives target stop; (3) keep same-host/loopback scope and never call the explicit fixture drain a production operator drain.

2026-12-08 Next: started-rollback preparation now loads the completed pre-start inventory when no `.rollback` snapshot exists; the real product ELF probe reaches the target fence/owner-hold and fails because Meta owner-drain Quiesce flushes under an active fence. Design and implement the authenticated install-fence+Begin-in-one-quiesce-barrier path (Meta and Auth), then continue prepare→owner-proof→target-proof→quarantine→End. Do not skip flush, weaken the fence, or fake the hold. Cross-host and power loss remain OPEN.

2026-12-08 Next: the Meta first-start→HashiCorp conversion is now exercised by nine separate real `compactfs server migration-rollout step` processes, not just the test coordinator helper. Next use the same product-ELF pattern for the real started-rollback lifecycle (prepare→owner-proof→target-proof→quarantine→end), binding it to the receipt/inventory produced by this conversion; then close the Auth-service conversion. Keep same-host/loopback scope and do not call the explicit source quiesce/native-drain fixtures a production operator drain.

2026-12-08 Next: the real Local-directory replacement gate now covers raid1/5/6/10/50/60/ec in online and quiesced windows, so the RAID/EC fixture step is closed at same-host/foreground-Repair scope. Next keep the two product tracks moving: drive `server migration-rollout step` from the real binary on an existing first-start config, then run the complete started-rollback lifecycle on the produced receipt/inventory. Physical hot-swap, real IO errors, torn writes, background rebuild, degraded writes, cross-host and power loss stay OPEN.

2026-12-08 Next: the disk-Data variant is done — 3/3 pairs positive, median −6.70% (3.508→3.273 ms/op), B/op 1.03–1.07 MB → 0.86–0.90 MB, so the control-plane win survives with durability in the path. Remaining perf item is the prepared/batch lane, which is blocked on a replica-engine fixture (see the next entry). The next real track step is the product-CLI `server migration-rollout step` rehearsal: the CLI is fully flag/TOML driven, so the existing first-start harness config can be serialized and driven by the real binary, keeping same-host/loopback scope.

2026-12-08 Next: the prepared/batch lane cannot be exercised by the bbolt direct fixture even with a batch committer — `PrepareBatch` requires a metadata engine implementing `meta.ReplicationPreparer`, and only the production `fs/replica.Engine` (plus test doubles) does. So the batch-lane A/B is blocked on a replica-engine fixture, not on committer wiring; do not repeat that dead end. Real next steps: (1) disk-Data variant of the matched A/B to confirm the −8.49% survives with durability in the path, (2) product-CLI `server migration-rollout step` rehearsal (the CLI is fully flag/TOML driven, so the existing first-start harness config can be serialized and driven by the real binary), keeping same-host/loopback scope.

2026-12-08 Next: (b) landed as commit "fix(core): prove direct versions from the owned snapshot image" — fallback-lane paired A/B is 3/3 positive, median −8.49%, B/op −18%; window CAS keeps its own predicate (caught by a real test). Next: (1) install a batch committer in the direct fixture and run the same matched A/B for the prepared/batch lane (production HA path), (2) run the disk-Data variant of the A/B to confirm the control-plane win survives with durability in the path, (3) then move to the product-CLI `server migration-rollout step` rehearsal. Keep every claim same-host/loopback; cross-host and power loss stay OPEN.

2026-12-08 Next: (a) is done — the same-window disk Data variant at `f8304693` gives 2.491 ms (memory) vs 3.157 ms (local disk) for 4 KiB, so durability is +0.68 ms / 22–29% and group commit can touch only that slice. Next: (b) cut one of the three per-commit `ExternalVersion` hashes (keep the in-transaction authoritative check), run paired A/B on both memory and disk variants, keep durability/SIGKILL tests unchanged; then (c) product-CLI `server migration-rollout step` rehearsal. Any conclusion stays same-host/loopback with no power-loss claim.

2026-12-08 Next: the five-track review at `563f5d75` (`docs/multiwriter-five-track-review-563f5d75-20261208.md`) corrects the write-path premise: the 4 KiB direct micro uses `backend.NewMemory()` Data replicas and loopback RPC, so 2.47 ms/op carries no data-disk fsync and cannot justify group commit on its own. Next three commits: (a) real-disk Data backend variant of the same micro to split control-plane vs durability, (b) one measured control-plane reduction (dropping one of the three per-commit `ExternalVersion` hashes, keeping the in-transaction authoritative check) with paired A/B and unchanged durability tests, (c) product-CLI-driven `server migration-rollout step` rehearsal. Do not start group commit before (a) shows durability is a material share.

2026-12-08 Next: the same-window paired A/B is done (old `c4084307` vs new `f15a8028`, median paired delta −0.73%), so the historical 40% gap is host-window noise and today's ~2.3 ms/op 4 KiB value is the group-commit before baseline. Next: server-side segmentation of that micro (Authority commands, JSON, Sync, allocation/GC, direct upload/publish) before designing any batching.

2026-12-08 Next: a current-HEAD direct fixed-raw write micro baseline is recorded (4 KiB median 2.22–2.33 ms/op on disk4) without any cross-window regression claim. Before group commit, run a same-window paired A/B between two source builds (`c4084307` and HEAD) to separate host load from source change; then proceed to server-side segmentation.

2026-12-08 Plan recorded: `docs/multiwriter-five-track-plan-20261208.md` orders the five requested tracks (HashiCorp production cutover, real started-rollback lifecycle, write-path group commit, RAID/EC online failure, direct/session gates) with per-track next steps and acceptance, and records the audit conclusion that `phase=target` plus plan plus grants is unreachable through the state machine, so the current fail-closed ordering must not be weakened. The engine switch is already wired and real same-host three-node CLI clusters exist; the remaining cutover work is the CLI-driven offline conversion/rollback rehearsal. Next: real started-rollback prepare node against live converted Authority, then the CLI-driven conversion rehearsal.

2026-12-08 Next: RAID/EC rebuild-window write gate now exists for raid1/5/6/10/50/60/ec. Run the same gate next with real Local member directories and an actually replaced member (not just in-memory backends), then decide whether a product-facing degraded/rebuild flow is warranted; no background rebuild claim before it exists. Keep the real started-rollback lifecycle (prepare→owner→target→quarantine→End) and the write-path matched A/B as the other two priorities. Do not promote same-host in-memory fixtures to physical failure, power-loss, or cross-host evidence.

2026-12-07 Next: continue the served-started-rollback lifecycle against real product processes. End now recovers the durable Authority-End-before-local-checkpoint crash window, requires the exact target-proof member set at `quarantine_partial`/`hold_ended`/`closed`, and validates a terminal `closed` checkpoint locally against retained proof plus durable state before credentials or Authority access. Do not synthesize artifacts or promote same-host fixtures to cross-host/power-loss evidence.
2026-12-08 Next: continue the HashiCorp production hand-off from the now-passing real Auth/Meta state-8 activation readback lane. Do not treat the same-host business-after-partial-grant recovery as cross-host, power-loss, complete operator drain, production conversion or formal performance evidence; next execute the complete real started-rollback lifecycle and write-path/RAID-EC gates against real processes.


2026-12-07 Next: continue the served-started-rollback lifecycle against real product processes. Owner and target checkpoint terminal retries are now local; do not synthesize artifacts or promote same-host fixtures to cross-host/power-loss evidence.

2026-12-07 Next: continue the served-started-rollback lifecycle against real product processes. Owner checkpoint terminal retries are now idempotent after `target_stopped`; do not synthesize artifacts or promote same-host fixtures to cross-host/power-loss evidence.

2026-12-07 Next: use the current-source old/current evidence as a correctness baseline, then continue the real staged started-rollback lifecycle and HashiCorp Authority production hand-off. Do not compare absolute throughput across different host-load windows or infer cross-host/power-loss qualification.

2026-12-07 Next: complete the real staged started-rollback lifecycle with product-owned Authority and target artifacts; keep operation and checkpoint preflight fail closed and do not promote same-host fixtures to cross-host or power-loss evidence.

2026-12-07 Next: exercise the complete staged started-rollback action against real product Authority and target processes with real durable intent, owner proof, conversion receipt, end/status support and quarantine roots. Do not synthesize artifacts or promote same-host fixtures to cross-host/power-loss qualification.

2026-12-07 Next: run full normal/race/vet/pure-build gates for retained target-proof recovery, then exercise the staged lifecycle with real target processes. Do not synthesize completion evidence or claim cross-host/power-loss.

2026-12-07 Next: exercise the staged prepare→owner→target→quarantine→End chain against real product Authority/target processes. The `hold_ended` crash boundary is now implemented; do not synthesize owner/target evidence or claim cross-host/power-loss from same-host fixtures.

2026-12-07 Next: run the staged End action with a real complete quarantine set and authenticate both normal and lost-response paths; do not claim physical or cross-host completion from same-host fixtures.

2026-12-07 Next: run quarantine only with real target/Authority roots and retain the active operation until a separate End/EndStatus finalizer is implemented. Existing same-host fixtures cannot be promoted to complete CLI PASS; cross-host, power-loss and formal performance remain open.

2026-12-07 Next: run target-proof action only against real prepared operation/runtime and target supervisors, then separately wire quarantine and Authority End. Existing same-host target-stop fixtures cannot be promoted to full CLI PASS; keep cross-host, power-loss and formal performance open.

2026-12-07 Next: run full normal/race/vet/pure-build gates for the staged owner-proof action, then use it only with a real prepared operation/runtime and authenticated Authority. Do not synthesize evidence or call this a complete started-rollback, cross-host, power-loss, or performance qualification. After that, wire real target proof/quarantine/End inputs as a separate step; owner_drained checkpoint persistence is now durable.

2026-12-07 Next: use the new live preparation action with a real product Authority process, then add authenticated owner-proof and target-helper producers; do not broaden the refreshed netns evidence.

2026-12-07 Next: run the new preparation action against a real product Meta/Auth process and then add real owner-proof/target helper producers; preserve response-loss retry and do not synthesize full rollback evidence.

2026-12-07 Next: wire the owner re-entry seam into a real product-owned started-rollback process rehearsal with durable operation, owner proof, target helpers, quarantine and Authority End; do not synthesize artifacts or broaden same-host evidence to cross-host/power-loss.

2026-12-07 Completed: source commit `ce2a05ca` was rerun on disk4 with rebuilt ELF `98f69dfd...`; Meta veth/iptables and Auth product netns normal/race gates all passed and are recorded in `docs/current-head-netns-census-ce2a05ca-20261207.md`. Next: produce the real product-owned owner/target artifacts and Authority End/quarantine rehearsal. Keep cross-host, power-loss and formal performance open.

2026-12-07 Next: add product-owned owner-drain proof and real target helper producers on top of the durable operation/intent generator; keep Begin response loss retryable and never synthesize proof or full CLI PASS.

2026-12-07 Next: build the product-owned operation/intent artifact generator on top of the live Begin→intent binding, then add real owner-drain and target helper producers. Do not synthesize proof or claim full CLI/cross-host/power-loss qualification.

2026-12-07 Next: connect the batch quarantine boundary to product-owned durable operation/owner/target artifact generation and real helper processes. Keep per-attempt reloads and do not claim cross-directory atomicity, cross-host, power-loss or formal throughput.

2026-12-07 Next: produce the durable operation/owner/target artifacts and real helper processes from product-owned Authority/target state. The new local executable binding is only a replacement guard; do not claim a full started-rollback CLI PASS or cross-host/power-loss evidence.

2026-12-07 Network isolation is refreshed at current HEAD. Continue building the real durable started-rollback owner/target artifact chain; do not broaden the netns results to cross-host or power-loss.

2026-12-07 Next live step requires a product-owned generator for the durable operation/owner/target artifacts and real helper processes on isolated disk4. Do not run or report a full CLI PASS from the existing target-stop fixture.

2026-12-07 Re-run the full repository gates for the started-rollback parallel runtime change, then continue the missing real product owner-drain/Authority hold/quarantine/End rehearsal. Keep the four-worker overlap bounded and do not call this a formal throughput or cross-host/power-loss result.

2026-12-07 Re-run the backup restore normal/race tests and full gates after increasing the fixture lease margin; retain the no-mutation-retry rule.

2026-12-07 readiness barrier 已通过 normal/race 与全量 go test/vet/pure build；下一步继续 started-rollback 真实三成员 CLI 工件与 owner-drain/End/quarantine 演练。

2026-12-07 Auth 产品 target-stop race 的 EOF 已通过 `RPCResponseWritten` 修复并完成 disk4 normal/race；提交前需完成全量 test/vet/pure build 并记录该提交。不要把本机 writer 写入返回外推为 peer receipt、跨机或掉电证据。随后继续实际三成员 started-rollback CLI 生命周期、Authority End/quarantine 演练；跨物理机与掉电仍外部阻塞。

2026-12-07 Fresh current-HEAD Meta network evidence is recorded. Continue with durable started-rollback product artifacts and target supervisors; do not broaden same-host results to cross-host or power-loss.

2026-12-07 Nested admin-config symlink escape is closed. The next live step still requires prepared durable operation/proof artifacts and real target supervisors.

2026-12-07 Credential cluster identity binding is closed before dial. The remaining live CLI work still needs prepared durable operation/proof artifacts and real target supervisors; existing product stop/inventory fixtures do not prove full started rollback.

2026-12-07 The started-rollback CLI assembly seam is implemented with explicit endpoint/credential/request/hook descriptor and fail-closed canonical file loading. Next is a real same-host product CLI run using prepared credentials and target supervisors, then a separate audit of cross-directory retry and End recovery. Do not infer lifecycle inputs or claim cross-host/power-loss evidence.

2026-12-07 Quarantine callback assembly is now available through `NewHashiCorpStartedRollbackQuarantineSet`, with durable manifest/inventory binding and idempotent partial whole-root retry. Next work remains wiring this adapter plus the existing target runtime and owner/Authority End callbacks into an explicit product CLI command with all endpoints/credentials/hooks supplied by the caller; do not infer them from paths. Cross-directory atomicity, cross-host, physical power-loss and formal performance remain OPEN.

2026-12-07 Next: replace the same-host target protocol fixture with explicit product target supervisors and quarantine/End callbacks before any CLI qualification; preserve the fail-closed boundary and do not call this cross-host/power-loss evidence.

2026-12-07 Next: wire the explicit runtime builder into a server command only with authenticated per-member endpoints and caller-owned stop/wait/quarantine callbacks; keep StartedRollbackIntent from silently falling through to Step and do not claim cross-host/power-loss.

2026-12-07 Next: use `OwnerDrainSource` with an explicit Begin callback when assembling started rollback, then bind caller-owned target stop/inventory/quarantine callbacks. Preserve one authenticated source for OwnerDrain/End and keep target lifecycle and cross-host/power-loss gaps explicit.

2026-12-07 Next: use `OwnerDrainCallback` with explicit authenticated Meta/Auth Authority endpoints when assembling the started-rollback command, then bind a caller-supplied per-member target supervisor set and quarantine callbacks. Keep Begin→target proof→quarantine→End in the remote owner barrier; do not add local no-op lease semantics or claim cross-host/power-loss.

2026-12-07 Normal and race current-HEAD netns evidence is recorded. Do not promote same-host results to cross-host or power-loss qualification; keep priority on the missing long-lived Meta/Auth owner-drain + Authority hold + quarantine/End coordinator.

2026-12-07 Re-run affected/full gates for the `ParallelComplete` opt-in and keep it disabled in production until callers prove independent completion directories and lifecycle ownership. Continue the open Meta/Auth long-lived owner-drain + Authority hold + quarantine/End coordinator work.

2026-12-07 Re-run affected and full repository gates after the refusal-matrix fixture reuse. Keep the production CLI and target-stop default unchanged; this only removes repeated test setup. Continue the open Meta/Auth long-lived owner-drain + Authority hold + quarantine/End coordinator work.

2026-12-06 Re-run the full Authority and repository gates after the bounded member inventory scan, then keep the production CLI on serial target stops until long-lived owner-drain/Authority hold/quarantine/End wiring exists. No package-level I/O overlap closes cross-host or power-loss acceptance.

2026-12-06 Review explicit four-worker `ParallelStop` only for callers that can prove independent lifecycle ownership; keep production CLI serial until the long-lived owner-drain/Authority hold/quarantine/End coordinator exists. Re-run any opt-in product fixture separately; same-host test evidence cannot close physical qualifications.

2026-12-06 Recheck the bounded HashiCorp materialization staging optimization under the full repository gates, then keep priority on binding the proven Meta/Auth batch inventory to a single long-lived owner-drain + Authority hold + quarantine/End coordinator. This local copy optimization does not close production cutover, cross-host or power-loss acceptance.

2026-12-06 Next: assemble a valid Authority migration manifest and target-manifest/engine-open chain before retrying product inventory; do not publish a target manifest alone or treat no-leader startup as a pass. Preserve strict identity checks and same-host-only scope.

2026-12-06 Next: resolve the observed Auth target/runtime `PeerNodeID` binding conflict with a versioned compatible identity contract, then rerun the real three-member Stop→batch inventory gate. Do not weaken unique manifest or strict state checks; cross-host/power-loss remain OPEN.

2026-12-06 Next: use `NewHashiCorpTargetStopInventorySetWithStateDirectories` in an opt-in authenticated Meta/Auth three-member assembly test, with real per-member stop/wait and local post-stop Inspect+SHA. Keep Authority hold through quarantine/End and label AuthServer helper versus Meta product ELF; cross-host/power-loss remain OPEN.

2026-12-06 Next: pass the explicit batch reader into authenticated Meta/Auth per-member supervisor sets and retain the Authority operation hold through inventory, quarantine and End. The repeated-scan bottleneck is removed, but product assembly, live post-stop readback, cross-host and power-loss remain OPEN.

2026-12-06 Next: bind the typed factory's two-phase stop boundary to authenticated Meta/Auth per-member inventory readers and retain the Authority operation hold through quarantine/End. The factory ordering is now strict, but CLI assembly, live post-stop readback, cross-host and power-loss remain OPEN.

2026-12-06 Next: connect the two-phase per-member boundary to authenticated production supervisors while retaining the Authority operation hold through inventory, quarantine and End; do not infer cross-host or power-loss semantics.
2026-12-06 Next: exercise the no-live-target stopped recovery through authenticated product inventory and retain the Authority hold through quarantine/End.
2026-12-06 Next: bind stopped-marker recovery to real authenticated per-member inventory and retain the Authority operation hold through quarantine/End; the marker alone remains a local owner-return proof.
2026-12-06 Next: add a target-owner lifecycle join that publishes durable stopped evidence after the same process confirms Run exit; coordinator-only receipts and accepted markers remain insufficient for recovery.
2026-12-06 Receipt implementation remains gated: accepted-only recovery needs either target-owned durable stopped evidence or a real `RecoverAccepted` owner callback that queries the same target; a coordinator-written receipt after `Wait` only moves the crash window and cannot authorize inventory/rollback.

2026-12-06 Next: before a full-member stop-all-then-inventory fixture, add a versioned durable accepted/stopped receipt and crash-retry semantics. The current per-member `Run` ordering must not be presented as all-members stopped evidence; do not wire the incomplete two-phase experiment.

2026-12-06 Next: assemble the typed factory into authenticated Meta/Auth/server lifecycle ownership, keep owner drain and the Authority operation hold through every per-member quarantine retry and End, and add real product integration tests. Do not change the legacy CLI default or infer cross-host/power-loss semantics from same-host markers.

2026-12-06 Next: connect `HashiCorpTargetStopInventorySet.Run` to the strict executor factory and authenticated product-owned per-member supervisors, then retain the Authority hold through quarantine and End. The adapter validates caller-owned evidence but does not create process lifecycle, CLI wiring, cross-directory atomicity, cross-host or power-loss semantics.

2026-12-06 Next: exercise the Authority liveness guards under the remaining real network isolation matrix and keep cross-host/power-loss claims explicitly blocked; do not treat same-host netns as physical-machine evidence.

2026-12-06 Next: connect the strict executor factory's target stop-and-inventory callback to authenticated per-member supervisors and retain the Authority operation hold through quarantine and End. The factory rejects missing callbacks but does not create production lifecycle wiring or cross-host/power-loss evidence.

2026-12-06 Next: connect the manifest-bound completion/intent directory maps to the authenticated per-member supervisor output and inventory producer, then retain the Authority operation hold through quarantine and End. The executor map source only loads canonical offline evidence and does not establish target stop/readback, cross-directory, cross-host or power-loss semantics.

2026-12-06 Next: bind each manifest member to an authenticated per-member target identity and post-stop inventory producer, then connect those callbacks to quarantine and End while retaining the source operation hold. Membership binding alone does not prove target stop, drain or cross-directory completion.

2026-12-06 Next: connect the fixed completion-directory loader to the authenticated supervisor's real per-member output and inventory producer, then retain the Authority hold through quarantine and End. The loader and adapter remain read-only evidence boundaries.

2026-12-06 Next: connect `StartedRollbackExecutor.TargetCompletions` to the authenticated target supervisor and post-stop inventory producer, then retain the Authority hold through quarantine and End. The new consumer only canonicalizes supplied evidence; it does not implement target lifecycle, cross-directory, cross-host or power-loss semantics.

2026-12-06 Next: consume the materialization checkpoint from the real target open/readback executor and retain the source owner fence through that lifecycle. The marker alone does not perform Node.Start, serving promotion, cross-directory atomicity, cross-host or power-loss recovery.

2026-12-06 Next: connect the injected Meta/Auth target-stop callback to an external supervisor that owns cancel/wait and post-stop inventory. Keep nil fail-closed and do not make Run self-cancel or infer serving authorization.

2026-12-06 Next: bind the batch decode allocation observation to a clean-tree before/after run if performance qualification is needed; do not infer end-to-end throughput from the parser benchmark. Continue HashiCorp target materialization and owner/target lifecycle integration.
2026-12-06 Next: exercise sidecar publication under parent replacement/race and then connect the versioned materialization checkpoint to real target open/readback. The preflight only narrows a known path failure window; cross-directory, cross-host and power-loss semantics remain OPEN.

2026-12-06 Next: connect the tested EndStatus finalizer to the real authenticated owner/target quarantine lifecycle. Keep EndStatus token-absence validation and OwnerDrain scope; do not infer target stop, cross-directory atomicity, cross-host or power-loss semantics.

2026-12-05 Next: connect the persisted started rollback intent to a real owner drain/stop and authenticated target-member readback executor. It must retain the Authority operation hold through all per-member quarantine/retry checkpoints, then end the exact token; do not route this state through legacy offline rollback or claim atomic cross-directory, cross-host or power-loss semantics.
2026-12-05 Next: add the authenticated owner lifecycle and target stopped/readback proof surface required by the persisted intent; product operation-hold routes are now callable, but no executor may infer drain or serving state from current status-only APIs.
2026-12-05 Next: add a post-End durable observer/finalizer before allowing any started intent to close; an ended hold must never be rebound by replay.
2026-12-05 Next: connect the observer to the real owner/target quarantine executor and add a closed-state completion representation; observer alone does not prove stopped writers or directory completion.
2026-12-05 Next: consume the checkpoint sidecar from an authenticated owner/target executor. Before advancing each stage, recompute member/inventory/map digests and recheck source operation through a live-safe authenticated path; keep callbacks outside the rollout flock and retain partial quarantine retry semantics.

2026-12-05 Auth HashiCorp/weighted same-host netns majority-loss evidence is refreshed at d54fde02. Next: implement durable Authority operation token/hold and versioned started/admitted rollback; keep physical cross-host/power-loss claims open.

2026-12-05 Per-member source-fence recheck is closed as a fail-closed observation hook. Next implement the durable Authority operation token/hold and a versioned started/admitted rollback intent; do not relax legacy rollback or claim this callback is atomic fencing.

2026-12-05 Whole-transition fixed-leader read-window retry and barrier-only comparison are closed in scope. Next: connect the authenticated proof to the real multi-member WAL/native materialization, Node.Start/serving hold, operator drain/fence and started fenced rollback; keep cross-host, power-loss and formal performance open.

2026-12-05 Next: connect the pre-start evidence package to a real multi-process transition executor and first-start open/readback. The v2 capture binding closes only offline association; it does not perform WAL/native conversion, operator fencing or serving authorization.

2026-12-05 Next: exercise v11 with the real multi-process Authority transition producer/consumer and complete operator Stop/Fence/Start/serving proof. The coordinator bridge is now versioned but does not claim WAL/native conversion, cross-directory atomicity, started fenced rollback, cross-host or power-loss semantics.

2026-12-05 pre-start rollback 已能跨 per-directory rename/Sync 中断恢复；下一步仍需把多成员 WAL/native materialization、真实 Node.Start/serving hold 消费、owner drain/fence 和 started fenced rollback 接到生产流程。跨目录原子性、跨机/掉电/正式性能保持 OPEN。

2026-12-05 pre-start package 已有 `server migration-authority-first-start` 操作入口；下一步必须把多成员 WAL/native materialization、真实 Node.Start/serving hold 消费、owner drain/fence 和 started fenced rollback 接到生产流程，再做三节点实际切换。CLI本身不提供这些语义，跨机/掉电/正式性能仍OPEN。

2026-12-05 新增 pre-start package plan/checkpoint 已绑定 exact fence/membership 并覆盖未启动 rollback；下一步继续真实 Node.Start/WAL-native executor、source operator drain/fence 与 started fenced rollback。此步不关闭跨目录原子性、跨机、掉电或正式性能。

2026-12-05 Authority fixture端口冲突已修复；下一步继续HashiCorp转换executor/started rollback和Meta/Data热点优化，保持跨机/掉电OPEN。

2026-12-05 request-local transfer decode cache已实现并有变更header回归；下一步继续HashiCorp多成员WAL/native、Node.Start/started rollback和owner drain/fence。PUT实测仍以durability syscall为主，不能为吞吐关闭Sync或改写确认边界。

2026-12-05 request-auth cache 的 signature、原始 request、exact scope 与 transfer identity 绑定已修复，已验证 context 改写/克隆直接拒绝；受影响包 normal/race通过。继续HashiCorp多成员WAL/native、Node.Start/started rollback和owner drain/fence，不能把本地认证优化外推端到端性能或跨机/掉电资格。

2026-12-05 `94701a27` 已提交 Files direct chunking policy cache；受影响包 normal/race、全仓 normal、vet、纯Go build均通过。继续HashiCorp多成员WAL/native、Node.Start/started rollback和owner drain/fence；该micro不改变正式性能与跨机/掉电OPEN项。

2026-12-05 old/current 2×(1k,10k) 已按每独立矩阵≤1M实际跑完并经独立verifier PASS；默认3×(1k,10k,100k)仍因floor超限保持拒绝，历史账本不改。下一步继续HashiCorp多成员WAL/native、Node.Start/started rollback和owner drain/fence。

2026-12-05 `f4a764f2` 已提交并绑定 RPC frame encoder reuse 局部优化；下一步继续 HashiCorp 多成员 WAL/native executor、Node.Start/started fenced rollback、operator drain/fence。source-capture 接 state8 仍需新版本协议；正式 old/current、在线 RAID/EC、跨机、掉电保持 OPEN。

2026-12-05 netns 多数派/leader-kill 回归已在 f4a764f2 后串行通过；下一步仍是 HashiCorp 多成员 WAL/native executor、Node.Start/started fenced rollback 和 operator drain/fence，不把同宿主证据外推跨机/掉电。
2026-12-05 old/current 3×1,000 基线绑定源码 `6668b50d`，当前 HEAD 为 `115a7b5d`（仅 docs）；下一步继续 HashiCorp 多成员 WAL/native executor、Node.Start/started fenced rollback 和 operator drain/fence，正式大矩阵仍按每矩阵≤1M单独声明。

2026-12-05 下一步继续 HashiCorp 多成员 WAL/native executor、Node.Start/started fenced rollback、operator drain/fence；source-capture 接 state8 需新版本协议，保持 fail-closed。正式 old/current、在线 RAID/EC、跨机、掉电仍 OPEN。

2026-12-04 下一步：继续补 source-capture bridge 的完整 operator/source→target 接线边界，尤其审查是否需要独立 state8/receipt 版本；不要把 v9 legacy lane 冒充完整 HashiCorp 生产切换。优先保留 durable fenced operation/rollback TOCTOU 为 OPEN，随后推进真实网络多数派与离线迁移 executor/回滚演练。

2026-12-04 Next bridge can consume `LoadMigrationSourceCapture` from a versioned MigrationRollout config/state field, preserving old states and exact native/fence binding. Keep loader evidence separate from operator drain, WAL/native conversion, serving, cross-host and power-loss claims. See[record](../../docs/migration-source-capture-loader-20261204.md).

2026-12-04 Next: add a versioned MigrationRollout config/state bridge for the validated source-capture artifact, preserving old states and requiring exact native manifest/fence binding before Stop/Fence/Start. Do not treat the new read-only validator as operator drain, WAL/native conversion, serving authorization, cross-host or power-loss proof. See [record](../../docs/migration-source-capture-source-binding-20261204.md).

2026-12-04 Next: retain the target/release_pending source-fence gate while continuing HashiCorp production cutover and real transition readback work; do not infer cross-host, power-loss, operator-drain or formal performance qualification from this local negative test. See [target fence record](../../docs/migration-rollout-target-source-fence-20261204.md).

2026-12-04 下一步继续 HashiCorp production cutover 的 source operator→target/state8/started fenced rollback；当前 Meta iptables/netns 证据已绑定 `616d655a`，仍不可外推跨机、掉电或正式性能。见 `docs/meta-iptables-network-isolation-616d655a-20261204.md`。

2026-12-04 Next: continue HashiCorp production cutover with product-binary migration executor/member-open/snapshot wiring and rollback rehearsal. Keep the new exact incarnation transport gate and same-host-only evidence boundary; cross-host, power-loss and default-engine qualification remain OPEN.
2026-12-04 state8 path binding 已实现：ConfigDigestVersion=2 覆盖恢复/回滚静态路径与三张 per-member map；旧无版本 state8 fail closed 且不自动重绑。见 [记录](../../docs/hashicorp-transition-path-binding-20261204.md)。

下一步继续将真实source operator artifact sidecar接入HashiCorp target/state8，或补完整started fenced rollback；本步preflight只读且不授serving，正式性能/在线RAID/跨机掉电仍OPEN。

下一步继续完整source operator→HashiCorp target/state8/started fenced rollback或远端FSM繁忙窗口；本步heartbeat优化不改变确认边界，也不构成正式性能资格。

下一步继续 source operator→HashiCorp target/state8/started rollback 的真实串接，或验证远端FSM繁忙窗口；Meta与Auth同宿主网络门禁已分别记录。正式性能仍需完整每矩阵≤1M预算，跨机/掉电保持OPEN。

下一步补 weighted Auth 旧进程存活+veth隔离→替代提交→恢复后首个 stale mutation 拒绝和水位不越 replacement cut；沿用真实多进程边界。之后继续 HashiCorp target/state8/started rollback与完整预算，保持跨机/掉电OPEN。

下一步继续 HashiCorp target 首启/完整 state8 与 started fenced rollback，或补实际网络隔离多数派丢失；性能脚本 root guard 已闭合，但完整1M per-matrix budget仍未证明，不能直接跑正式old/current。

2026-12-04 继续完整Meta/Auth source operator和全部mutable owner drain，将本步真实native checkpoint/计划ID串入HashiCorp target启动/state8与started fenced rollback，并验证实际远端FSM/换主繁忙窗口。纠正旧条目：scripts/verify-old-singlewriter-formal.py的矩阵/expected-current commit+tree已参数化，不要重做；剩余是每独立矩阵≤100万的完整预算与执行计数。3×(1k,10k)已知floor1,031,097超限，3×1k的96,414只是floor非完整cap；保留默认、声明矩阵和历史账本，不为PASS缩减实跑。 见[实现与实测](../../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 局部migration本地争用修复已通过本步资格，下一步继续真正Auth远端FSM/换主繁忙窗口及完整source operator：有效native/raw Auth checkpoint、所有mutable owner drain、原cut fence、全员Stop/Wait、离线executor与started fenced rollback。普通Check/View/public image或membership capture不可泛化为native-held可重入。正式旧新verifier参数化/固定矩阵与RAID/EC剩余项继续推进；每独立矩阵≤100万，历史账本不改。 见[修复与实测](../../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 本轮认证source capture/实际group接线与串行真实产品资格已完成，完整门禁及独审通过，见本步报告。下一步先用实际Auth换主/远端Apply复现或排除quiesce(native applyMu→Authority)与FSM反向锁序，再接真实native/raw Auth checkpoint、原cut fence、全员Stop/Wait、离线executor/回滚；不要把本轮b×32测试NativeMigrationID当真实native计划。正式旧/新verifier参数化及固定矩阵A/B仍待做；用户已确认100万按每个独立矩阵，历史累计超限不再作为本轮阻塞，旧账本不改。 见[实现与实测](../../docs/weighted-source-capture-20261204.md)。

2026-12-04 在本地QuiesceProof死锁修复提交后，集成并实际编译/测试认证source capture与membership v2：私有冻结稿 /srv/compactfs-xfs/disk2/cpfs-source-capture-20261204-3r6dl8y2 的 authority-owned（7Go）与cli-owned（3Go），当前均未Go/gofmt/产品验证；还需真实Meta/Auth产品路由/捕获/旧cut fence负例。production Authority ClusterID与Raft GroupID不同，v2必须从实际owner取groupID，不能用same-ID夹具绕过；保留v1 canonical bytes。随后接Auth raw checkpoint、所有mutable owner drain、真实Stop/Wait与native证明，不能把现quiesce当drained。见[当前前置修复](../../docs/files-quiesce-proof-writer-lock-20261204.md)。 Auth源adapter还有未复现的静态锁序风险：Quiesce持native applyMu再进weightedView/raftApplyMu，重选主FSM可能反序；必须定向验证/修复，synthetic capture不能替代繁忙真实产品安全。

2026-12-04 下一独立实现应推进完整migration-source prepare：actual Meta/Auth Run完成初始化/业务Close→新认证source capture在quiesce中固定cut、CPFSAIM1、membership与有效native checkpoint→纯canonical Authority manifest/native ID→既有fresh exact-cut fence RPC（捕获后写入必须拒绝原attempt）→真实源Stop/Wait→离线校验/fence/native drain证据→已有receipt/seed/roots/bundle与state8。Meta image为有效Bolt/placementDB+writerleaseJSON；Auth CPFSANS不能冒充auth.db，需同cut现有Snapshot/ReplicaRestoreExactGeneration。还须排空所有mutable owners，不能只凭mutationOps=0/Drained:true；不开TTL跨RPC锁。 见[进程恢复与实测](../../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 下一步从显式state8 consumer继续：补完整源产品operator认证drain/fence（当前Meta源quiesce/native drain明确fixture）、started全员fenced rollback及源恢复后的closed状态查询；保持原intent/proof/plan/time不刷新。随后回到绑定clean HEAD的正式旧新矩阵和剩余RAID/EC/direct/session项；每独立矩阵最多1M，历史累计账本保留而不阻断。 见[实现与实测范围](../../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 下一步仍需显式state8/proof5 lane：在旧runProofCommand前分支，新增并绑定CPFSAIM1目录；先恢复原activation intent，不回旧Inspect/finalize；实际Complete后认证采集whole proof并不可变发布，固定当前leader/completion/AuthorizedAt与原serving plan，持久release_pending后Resume。恢复优先原intent/proof/plan，partial/business后绝不重采；started新lane旧offline rollback须在任何argv/move前拒绝。 见[实现与实测记录](../../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 下一步显式新coordinator lane（计划state8/proof5）：先no-replace持久原completed inventory+activation intent，再发布精确activation release/等Complete；由Step直接认证collector并持久原ProofSet，再Prepare固定AuthorizedAt/exact serving plan，写release_pending后Resume。intent/proof/plan已可见而state未写的接缝须先加载校验原字节，禁旧finalize/Confirm/Inspect重扫；partial/business/failover/cold只Resume，started/admitted rollback仍需freshfence。旧state1..7/opaque lane不升级不放宽。 见[实现与实测记录](../../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 下一独立步必须实现 authenticated whole-target collector/semantic consumer，再显式新coordinator lane（计划state8/proof5）连接原固定seed/full inventory/receipt/source/bundle/Complete/origin与首leader→全员member→末leader同term/sharedcut。RPC须由Step持有固定endpoint/admin身份直接取得，不能把Confirm stdout或CLI selfSHA当认证；新原seed tree逐员对原库存。proof aggregate须≤原release plan32MiB；在任何grant前持久固定validated ProofSet/原exact plan+time/release_pending，partial/business后只恢复原字节、不重新Confirm/采样或刷新期望。原v7/rawdigest路径不放宽，started/partial/admitted回滚需freshfence。每个独立性能矩阵≤100万文件对象/操作记录，历史累计账本不作新矩阵上限。 见[实现与真实验证](../../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 将本地strict seed-history与现有初始化effects、serving history及authenticated全员member capture在同一受验证window联合消费；本API不是whole-target proof。继续原coordinator raw raft.db读回/release_pending/partial恢复及started fenced rollback，正式文件性能与物理资格另验。 见[实现与真实回归](../../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 继续完整seed→current控制历史及authenticated全员语义转换consumer，接原coordinator raw raft.db读回/release_pending和started fenced rollback；正式old/current文件对比须参数化声明矩阵并绑定最终HEAD，不得把本步ReadyInactive compute RPC screen替代该资格。default5s/实际Data心跳与active文件收益另测。 见[实现与固定A/B记录](../../docs/meta-registration-cohort-20261204.md)。

2026-12-04 继续全员 authenticated semantic transition consumer：固定原 seed/source/receipt/leader cut，补完整 Raft control history，再接原 coordinator raw-readback/release_pending/partial恢复与 started fenced rollback。serving history 不提升整体完成状态；心跳重复 barrier/吞吐瓶颈单独实现实测，不牺牲 Sync/quorum/RF3。 见[实现与实测记录](../../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 成员本地证据之后，优先实现固定原leader锚的全员语义proof-set/控制历史与verified serving consumer，再接v6 release_pending及fenced rollback。原post-activation raw raft.db inventory冲突不可简单忽略/刷新expectation。正式busy-capture/drain和吞吐差距仍需单独实现/实测；每独立基准矩阵≤1M对象/记录，默认verifier矩阵不改。 见[接口与实测记录](../../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 下一步仍是全员 bound follower/native/durable 转换证明、完整 held/control 历史及 verified transition consumer，继而接入原 v6 coordinator 的 durable release_pending/serving，并保持原 inventory/tamper/rollback。可复用已闭合的 Prepare/Resume serving release 执行器；不得把 opaque proof 字节和新 plan 当自动证明。原 coordinator post-activation readback 及 fresh-fenced rollback 仍 OPEN。性能继续按每个独立矩阵<=1,000,000对象/操作记录，正式 old/current、新HEAD性能和物理验收仍未闭合。 见[执行与实测记录](../../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 下一步实现固定原 inventory 的版本化 whole-target transition consumer：补 follower/全员与控制/held 历史证据；先持久化 fixed validatedProofSet、release_pending 与 exact grants 再放行，部分 retry 不得业务后 recapture。修原 readback-after-confirm 并演练 fenced rollback。 见[实测记录](../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 Product initialization capture is implemented/qualified; do not redo. Next implement whole-member/follower capture and classification of allowed initialization effects in the tail, versioned original full inventory transition consumer, then persist fixed validatedProofSet, release_pending and exact per-member grant plan BEFORE first authorization. Partial retries must reuse historical proof after legitimate writes; started/admitted rollback needs fresh fence. Original coordinator readback conflict, ordinary/formal throughput gap and physical/RAID qualifications remain OPEN. Each independent benchmark matrix≤1M; disk2/disk4 only. See [record](../../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](../../docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 Definite preappend refusal repair is complete; do not reimplement. Next implement actual Meta/Auth product initialization capture inside the existing verified durable window, with owner publish/revoke, exact admin RPC/CLI and real held product normal/race tests; never wrap Auth Verify in Quiesce. Whole-member consumer/release intent/fenced rollback and ordinary/formal throughput remain OPEN. Every independent performance matrix<=1M; no /data1. See [record](../../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Both snapshot term-conflict scanning and lost-ACK forward-floor repair are now qualified; do not reimplement. Next assess ordinary Meta quorum/RPC/application-WAL costs or reproduce the separate definite preappend Authority error classification; each independent implementation gets its own commit and real negative test. No current throughput gain measured. Production HashiCorp initdone/whole-member proof/release intent/partial-grant retry/fenced rollback and physical qualifications remain OPEN. Each independent benchmark matrix≤1M; no /data1. See [record](../../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Snapshot term-conflict floor repair is committed after real old/fixed evidence and all main gates; do not reimplement it. Next reproduce the independent leader forward-hint edge when ACK loss leaves next below a newly compacted follower snapshot; preserve exact successful ACK before match/voting/commit. Ordinary throughput remains unqualified; assess Meta quorum/RPC scheduling or definite preappend Authority refusal separately, each one commit. Original HashiCorp product-init/whole-transition/release-intent/fenced rollback remains OPEN; each independent benchmark matrix≤1M. See [record](../../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current3989 runtime diagnostic complete with retained external root preflight failure, no overall PASS and no extra run. Private outer dependency guard v2 now passes9 Python synthetic controls (precheck failure/timeout blocks, exited-state classification, real CLI exec retainsPID); neither version has launched real CompactFS. Next actual matrix must use it and pass fresh preflight; original diagnostic failure remains unqualified, no rerun. No user-process action. Next assess Meta quorum/RPC/application-WAL wakeup costs with fresh nonce/quorum/nativeSync/RF3/lease/Close unchanged; aggregate sched is wakeup attribution, not cancel CPU or ACK fraction. Do not rerun rejected fused Gate/turnover candidates or assume unmeasured Data Sync overlap helps. Production initdone/whole-member proof/release intent/fenced rollback remain OPEN; each independent matrix≤1M. See [record](../../docs/multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked Close topology fix is complete; do not reimplement it or the rejected fused Gate fold. Next bind clean committed product/SDK to one bounded existing Meta/Data runtime trace diagnostic for actual durable I/O critical path (diagnostic overhead, no performance qualification), then choose measured optimization. Each independent matrix≤1M and disk2/disk4 only. Production HashiCorp initdone/all-member transition/release-plan remains OPEN; local native/durable verifiers are already complete. See [record](../../docs/core-linked-close-topology-20261203.md).

2026-12-03 Supersedes pending fused screen below: complete and NOT_ADOPTED, do not rerun for PASS. Next independently assess linked-file Close topology contention with orphan/ref/lock-order regressions, or bounded existing Meta/Data runtime trace for durable I/O critical path. No new optimization accepted yet. Whole-member HashiCorp init/transition/release-plan work remains OPEN; independent matrix≤1M, no /data1. See [record](../../docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 After committing the separately validated read peer-retirement fix, evaluate the isolated fused create/prepare entry Gate fold draft. Rebind to the new clean baseline, preserve two generation admissions, prepare credentials/canonical Gate, all ranges/Sync/RF3/Close, and freeze an independent≤1M A/B matrix before workload. Existing production initdone/whole-member proof/release-plan gaps remain next production work; do not repeat already completed local durable verifier. See [record](../../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 Continue from durable/native local verification toward actual per-service product initdone producer and versioned whole-member transition consumer. Persist fixed validated proof+release plan before any grant; partial-release retries must not recapture a historical live cut after business writes. Keep original legacy inventory FAIL/rollback exact checks and hold. New API is leader-only/local, bounded and conservative when old WM anchors are no longer retained; it cannot alone replace whole-target proof. Formal performance gap remains OPEN; each independent benchmark matrix≤1M file objects/operation records per user, with no historical cumulative veto. See [record](../../docs/hashicorp-durable-state-verification-20261203.md). Product capture must bind the current Meta init generation after FenceAll→Bind→services publication; do not wrap Verify in Auth.QuiesceForAuthorityMigration because both acquire live applyMu. Simultaneously held external Auth blocks Meta catalog initialization, so keep one Authority-service rollout scope until a narrow authenticated initialization-read protocol exists. Next performance evidence must profile the current SDK ELF; the FUSE create/open fusion candidate does not directly affect SDK oldcmp.

2026-12-03 Online full native-content verification is now implemented and main-qualified; do not restart that primitive. Next consume it with authenticated owner Raft log/snapshot coverage and actual product initialization-done evidence, then versioned whole-target transition verification/coordinator repair. Persist a fixed validated proof and release intent BEFORE first serving grant; preserve original completion producer/time/bytes, and partial-release retries must not rerun historical cuts after legitimate writes/new terms. Preserve legacy/offline/tamper/intact-root rollback; admitted targets require fresh fencing. Native DTO/digest still grants no serving authority. No new benchmark executed; each independent future matrix≤1M with complete declared budget, historical ledgers unchanged. See [online verification](../../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Meta process test integration is COMPLETE, superseding the earlier SHA38b6/pending entry below. Final test6ff has a documented minimal minority typed-EOF cleanup correction, original v10 FAIL retained; isolated actual28 normal/race and all main gates pass. Next implement owner-verified versioned whole-target initialization transition and coordinator consumer, including actual Meta FenceAll/Bind/native/service readiness, and durable validated proof/release intent before any serving grant. Partial-grant retries must handle legitimate writes and new terms without refreshing historical hashes or rerunning the old cut. Preserve strict inventory/tamper/legacy/offline/intact-root rollback lanes; admitted-target rollback needs fresh fencing. The external ProofSet in product tests remains a fixture. Future independent benchmark matrices each ≤1M objects/operation records, historical ledgers unchanged; no new matrix was run. See [record](../../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Next independent step: integrate the unchanged isolated cmd/server/first_start_serving_process_linux_test.go (SHA38b6beb352570e98cb258f92bc49c5fe9d1b0316a82f5bcc4e7db6b9ba0c02d6) after this core commit. Preserve v1-v6 failures and v7/v8 actual Meta normal/race passes, rebind the complete final core and run committed-parent normal/race plus required main gates. Do not alter its cold restart or authorization assertions. Then continue the verified whole-target initialization/transition producer and coordinator consumer, durable release intent before any serving grant, and fenced rollback. External proof remains a fixture; original coordinator readback failure, cross-host/power loss/formal current old-new and throughput gap remain OPEN. Future independent benchmark matrices require a full declared≤1M object/operation budget; historical ledgers stay unchanged. See [cold replay](../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Actual Auth v2 process mechanism is now qualified normal/race; the isolated auth-draft two tests are integrated after0fc1fd57, not pending implementation. Next qualify actual v2 Meta Run including post-activation FenceAll/native identity/services, then produce/consume versioned whole-target initialization transition evidence and persist validated proof/release intent before distributing grants. Do not substitute the Auth fixture digest for verified proof, discard raft.db from inventory, refresh expected hashes, or use legacy proof for v6 serving. Preserve strict staging/tamper/legacy/intact-root rollback lanes; admitted-target fenced rollback and physical/performance remain OPEN. See [record](../../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Next resume the concrete real AuthServer.Run three-process serving test after committing the separate Complete re-election fix. Draft is isolated/uncommitted at /srv/compactfs-xfs/disk2/cpfs-auth-first-start-serving-process-20261203-6kcraryi/auth-draft (base6f3; only cmd/auth/native_snapshot_process_linux_test.go new cross-engine op and first_start_serving_process_linux_test.go). The isolated draft has since compiled and started its independent qualification using an exact copy of the frozen four-file core fix (parent6f3 plus explicit patch hashes). Its first run failed before target startup because the new fixture omitted physical replica credentials; the failed ELF/logs are preserved and the Auth agent is correcting that fixture. Rebind to this actual committed kernel before integrating completed reviewed Auth test sources into main; do not touch engine2. No product qualification is granted by this core-fix commit. The draft uses an actual verified immutable native checkpoint+runtime copy with exact logical source-cut checks, explicit fixture external proof SHA, actual Run held→init→grant→failover/minority/recovery and complete token/revocation/catalog/exit checks. Then implement whole-target transition proof/consumer+durable release intent; preserve original actual readback FAIL. See [record](../../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Next implement real owner-produced initialization-transition proof and whole-target consumer, using ObserveHashiCorp plus actual post-activation Meta FenceAll/BindAuthorityIdentity/Auth effects. The new separate serving hold is wired, but no proof-set verification/auto grant exists and v6 remains staging only. Persist validated proof+release intent before any grant; retries after partial admission cannot revalidate an old exact live cut. Add actual AuthServer.Run/MetaServer.Run three-process held→Complete→operator-grant→failover→minority refusal and new fenced rollback, preserving old full inventory/tamper and actual FAIL. See [record](../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Next integrate a versioned product serving hold and owner-generated initialization transition using ObserveHashiCorp. Preserve the old exact offline/pre-start/tamper/intact-root rollback digest lane and explicit legacy resume behavior. Meta FenceAll/BindAuthorityIdentity occur AFTER Authority activation, so callback-only receipts are insufficient; include bootstrap/forward/control entry gates and actual Meta/Auth readiness. Persist validated proof/release-pending intent before idempotent serving release. Real counterexample remains OPEN; no performance rerun is needed for this correctness path. See [local observation](../../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 Next wire consistent local Store/Node observation into a versioned Authority/runtime migration attestation and coordinator authorized pre/post activation transition. Primitive is now implemented/tested but is local-only; separately bind real barriers/term/quorum/FSM/snapshot/native/receipt/sidecars and permitted Meta FenceAll/Auth Bootstrap effects. Preserve exact full pre-release/offline inventory/tamper/intact-root rollback and old FAIL; do not merely discard raft.db or refresh expectedDigest. First real v2 counterexample remains exactREPRODUCED. Prepared-turnover stays NOT_ADOPTED; no new performance matrix needed for this correctness path. External/physical/formal-current gates remain OPEN.

2026-12-03 Next implement consistent owner-side logical Raft observation as a necessary narrow primitive, then version/bind authorized first-start activation transition; agent implement_consistent_raft_observation has isolated base02bd prototype in progress, not main/tested/API yet. Real activation seam is now REPRODUCED (single v2 FAIL), superseding earlier speculation. Preserve full pre-release/offline inventory/tamper/intact-root rollback checks; never merely ignore raft.db or refresh expectedDigest. Actual Meta FenceAll/Auth Bootstrap can advance application cut; no-op fixture alone cannot qualify final repair. No new performance run is needed for this correctness primitive; prepared-turnover remains NOT_ADOPTED. Physical/external/formal-current gates stayOPEN.

2026-12-03 Do not adopt/rerun prepared-turnover merely to reach PASS: fixed scalar median2.688042% missed original5% despite real reduced standalone cleanup and correctness/audit PASS. Keep exact4f+4prod source/tests/artifacts. Next production work remains actual activation/public-Step counterexample rebound to6867eb2a with helper deadlines/owned process-group cancellation/strict join and early baseline capture; agent has exclusive Go window after documentation gates. First original attempt stopped at native32-head gate, so activation/inventory conflict still NOT_REPRODUCED. Future independent matrices must predeclare full≤1M budget and a meaningful mechanism. Formal current old/new, export latency, full conversion/operator rollout and physical gates remain OPEN.

2026-12-03 Next production test: rebind the real activation/public-Step helper to this native HeadHash fix; first retained attempt stopped before target start and proves no activation/inventory failure. Tighten helper deadlines and owned-process cancellation first (source review found parent-only kill could leave separate lifecycle process groups). Keep full inventory/tamper/rollback checks. Prepared-cleanup turnover is separately rebased to4f0eadc8 and passes isolated affected/fullrace/fullrepo/vet/build; fixed A/B preparation remains UNADOPTED with no measured result. A/B stays bound to4f plus its four production-file overlay, not this later main ELF. Preserve per-independent-matrix1M cap and all physical/external OPEN gates.

2026-12-03 Next isolated candidate is prepared cleanup turnover for scalar create-with-lease: current fast path calls PrepareAcquire and bypasses ordinary AcquireAfterRelease. Artifact `/srv/compactfs-xfs/disk2/cpfs-prepared-turnover-20261203-_jknxsi2`, archive31b, v2 patch9dc609f7 remains UNTESTED/UNADOPTED and must rebind to this independent panic-fix commit before focused/full gates. Retain default-unknown old-borrow return, linked old deadline/cancel, complete-range shape classification and new leaseCleanupOwned defer; K8 untouched. One old-source controlled window proves one extra independent release, not per-file average or speedup. Do not rerun verifier parameterization: historical dbdf3e7b/4e959e14 and3×(1k,10k) qualifications already exist; current new-HEAD formal reuse needs a new compliant frozen matrix because source budget floor for3×(1k,10k) is1,031,097>1M. All external/physical OPEN gates remain.

2026-12-03 Native-prefix/WAL-suffix completion is implemented, independently reviewed, screened and main-gated; do not repeat its A/B or call it complete write-path qualification. Next source/profile audit should identify a separate remaining serial journal/native/RPC boundary while retaining original Sync/ACK, failure prefix, lease/CAS/quorum and formats; do not re-propose rejected parallel prepare or nonexistent K→1 namespace savings. Keep scalar whole-file primary5.69246% separate from K8secondary0.93210% and separated export paths. For every new matrix freeze source/ELFs/metrics and complete independent audit costs within user per-matrix1M before load. Full external per-service Meta/Auth/native lifecycle, half-open/detached recovery, formal old/current, cross-host and power-loss gates stay OPEN.

2026-12-03 Do not re-adopt or extend the failed begin/prepare parallel screen. Implement/test the separately reviewed create native-prefix/WAL-suffix exact-range consumer in isolation: keep namespace committed/Pending before native Apply+Sync, then combine namespace Applied and staged WAL-only lease suffix in one durable Authority transaction, preserving original prefix failure/reopen and unknown-outcome semantics. Source predicts Authority Tx3→2, not a native Sync reduction or measured speedup. New API, production wiring, full gates and a fresh predeclared per-matrix-budget A/B remain required; include independent terminal rescan cost before freezing that matrix, since it exceeded the rejected screen's observation reserve. Full operator/physical qualification stays OPEN.

2026-12-03 Scope mismatch repair and complete main gates are finished; next run the predeclared independent begin/prepare parallel A/B after the quiet window (512 files per branch, alternating AB/BA/AB, actual RPC/frame counts, full reads/RF3, unchanged 5%/2-of-3/zero-failure gate). User explicitly clarified the 1M cap applies per independent matrix, superseding cumulative history guards for new matrices; preserve original ledgers and failures. Do not adopt or claim speedup before evidence. Full external per-service Meta/Auth/native lifecycle, half-open seed rollback, historical detached-root recovery, conversion, cross-host and power-loss qualification remain open.

2026-12-03 Completed opened-root rollback gates pass; next finish the isolated begin/prepare batch serialization candidate, preserve its late-panic arbitration counterexample and fixture-cut failures, and clarify/audit the declared real A/B budget before running it. Reproduce the independent Meta/Auth Authority-cut scope mismatch through real handlers before claiming full external lifecycle. Full external Meta/Auth/native operator lifecycle, half-open seed rollback, historical detached-root recovery, conversion, cross-host and power-loss qualification remain open.

2026-12-03 Next: independently reproduce and repair opened-root rollback at the public coordinator boundary. The current sequence moves nested HashiCorp state before a manifest-only root rollback that rejects Node.Start's database/marker; a safe fix needs proof-bound whole-root validation/quarantine and retry handling. Auth same-canonical-fence retry is implemented. Real external Meta/Auth/native lifecycle, conversion, cross-host and power-loss qualification remain open; the stopped-source input contract is intentional.

2026-12-03 Proof-evidence ordering is repaired; next independently reproduce the source-reviewed real seams: Auth same-canonical-fence retry through its actual Quiesce gate and proof-bound whole opened-root rollback without moving nested state before validating the root. Then assemble real external multi-process lifecycle; never replace missing Meta evidence with synthetic evidence under a full PASS claim.

2026-12-03 After the proof-evidence-before-release repair, reproduce two source-reviewed external seam gaps independently: opened-root rollback ordering with nested state, and Auth same-canonical-fence retry through Quiesce. Preserve strict offline root validation and real CLI/admin gates; only then attempt full Stop/Fence/Start/confirm/rollback qualification.

2026-12-03 Next independent repair: validate Meta/Auth/native target proof evidence before first-start finalize can publish conversion evidence or release activation; keep the later readback/fail-closed gate and add a no-release negative control. Then exercise real external Stop/Fence/Start/confirm/rollback. Opened-root finalization and root-sidecar placement are implemented; synthetic fixtures remain separate from conversion/cross-host/power-loss qualification.

2026-12-03 Next: exercise the bound receipt ID through a real external Stop/Fence/Start/confirm/rollback seam, then add phase-aware opened-root validation after Node.Start. Keep synthetic conversion payloads separate from weighted-WAL/native and cross-host claims.

2026-12-03 Rollout ID syntax regression is fixed with old-code FAIL evidence. Next independently bind receipt-backed new rollouts to the validated existing source fence ID, preserving historical state identity/rollback; then fix post-Node.Start finalization's offline-root rejection before the real full lifecycle.

2026-12-03 Before the real external full lifecycle, reproduce and fix two concrete integration blockers independently: rollout MigrationID must be a valid fence ID and bind the preexisting receipt/source fence; post-Node.Start finalization must validate opened runtime identity without weakening offline manifest-only root staging. Keep original failures and do not replace real fence checks with synthetic envelopes.

2026-12-03 下一步：用新接线的 `server migration-rollout` 入口，把真实三成员 root-set、seed/sidecar、receipt 与 native manifest 串成 external Stop/Fence/Start/confirm/rollback full lifecycle；失败保留 INCOMPLETE 原始证据。weighted-WAL/native conversion、operator fence、跨目录原子、跨机和掉电继续 OPEN。

2026-12-03 下一步：在不扩大同机证据口径的前提下，把真实 Auth 三成员 seed/sidecar/receipt 与 `MigrationRollout` 的 external Stop/Fence/Start/confirm/rollback 串成一条可审计 full lifecycle；若命令适配器或 activation completion 缺失，保留 INCOMPLETE 原始证据，不伪造 PASS。weighted-WAL/native conversion、跨目录原子、跨机和掉电继续 OPEN。

2026-12-03 下一步：把已验证的 root-set CLI、真实 seed/sidecar/receipt/native inventory 与 `MigrationRollout` 的 Stop/Fence/Start/confirm/rollback 外部命令串成一条可审计三成员 full lifecycle；任何失败/不完整都保留原始证据。weighted-WAL/native conversion、operator fence 的真实外部实现、跨目录原子、跨机和掉电继续 OPEN。

2026-12-03 下一步：用 root-set CLI + seed/sidecar + receipt 驱动一次真实三成员 MigrationRollout full lifecycle（含 external Stop/Fence/Start/confirm/rollback），并保留失败/不完整证据；weighted-WAL/native conversion、跨目录原子、跨机和掉电继续 OPEN。

2026-12-03 下一步：用真实 weighted receipt/native manifest 驱动 fresh-root MigrationRollout 全阶段（Stop/Fence/Start/confirm/rollback），并记录 per-member rollback 的 partial-failure 证据；继续保持跨目录原子、weighted-WAL/native conversion、operator fence、跨机和掉电边界 OPEN。

2026-12-03 下一步：为 fresh-root first-start rollback 接入显式 per-member quarantine（复用 root manifest-only 语义，缺失/部分移动 fail closed），然后以真实 weighted receipt/native manifest 驱动 MigrationRollout；继续保持 weighted-WAL/native conversion、operator fence、跨机与掉电边界 OPEN。

2026-12-03 下一步：把 fresh Authority root-set 接入 MigrationRollout first-start 校验和 rollback，使 primary/其他 member roots 都走明确的 manifest-only 语义；继续保持 seed/CPFSAIM1、weighted-WAL/native conversion、operator fence、跨机和掉电边界分开。不要把 root-set unit/race 证据写成生产切换 PASS。

2026-12-03 修复回归且三轮 aggregate batchcmp 已完成；不要重复同一 aggregate 矩阵。若需评估 `direct.begin_prepare_batch` 单项收益，先增加不改变其他 whole-file batch 行为的实际方法计数或 paired capability-off A/B；随后回到 HashiCorp engine-open/snapshot/member wiring 与离线迁移 executor/rollback 优先项。

2026-12-03 After `48f6cbe2`, rerun only the declared clean exact-ELF K=1..8 diagnostic if cumulative file/object/record budget allows. First audit cleanup-permit behavior and report actual combined paths; do not treat the repaired 8-file regression gate as throughput. Keep the retained 1000-file FAILED report, cross-host, power-loss, formal old/current and HashiCorp production cutover open.

2026-12-03 After `2e185eeb`, bind a fresh same-host K=1..8 exact-ELF A/B only if the declared matrix and cumulative file/record budget fit. Report actual batch/fallback paths; do not infer gain from capability. Keep cross-host, power-loss, formal old/current and HashiCorp production cutover open.

2026-12-03 Replay read batching is committed and verified without a throughput claim. Next optimization candidate is the optional whole-file `direct.begin_prepare_batch` control path, but it requires a new strict capability, fallback/no-leak tests, SIGKILL/reopen gates and a fresh A/B; the stopped NativeRange matrix remains untouched.

2026-12-03 Current three-process HashiCorp product failover gate is rebound to `4c5f0987`. Next independent cutover step is real multi-member migration/rollback wiring and engine-open/member/snapshot evidence; do not call this relay test cross-host or weighted-WAL conversion.

2026-12-02 Live weighted stale-leader gate and the offline `migration-authority prepare|rollback` CLI are committed and verified. Next: bind engine-open/member/snapshot wiring and a real multi-member Authority migration executor/rollback rehearsal; keep directory staging separate from weighted-WAL/native conversion and serving promotion.

2026-12-02 Implement and test the missing weighted live-stale-leader netns window, then add a strict server migration-authority prepare/rollback CLI around the existing offline directory executor. Keep same-host network evidence separate from cross-host/power-loss and real weighted-WAL conversion.

2026-12-02 After the current HashiCorp netns gate, continue Authority production cutover: bind engine-open/member/snapshot wiring and offline migration executor/rollback with real multi-node evidence. Do not promote same-host netns to cross-host or power-loss qualification. NativeRange A/B remains INCOMPLETE; any new cleanup matrix must be separately frozen.

2026-12-02 Do not resume the stopped frozen A/B or alter its matrix. If a cleanup-drain/product capacity improvement is pursued, make it an independent predeclared change with affected tests and a fresh A/B plan binding both variants. Keep candidate6ad4151b, planV2 and raw 01-A immutable; no performance claim.

2026-12-02 Finish main post-fix NativeRange wiring normal/race/full/vet/build, then commit and bind that clean candidate to the preserved AB/BA/AB planV2 under disk2 nr.RbJ9. Shared84SDK,128scalar+128K8 each case plus64+64warm, full readback, actual13startup observations and stopped DB/RF3 audit; dual wall/monotonic screens must both pass, qualification remainsfalse. Never measure kernel-only or pre-fix source.

2026-12-02 Finish the independent weighted pending eligibility fix normal/race/full gates and commit before restoring the saved NativeRange production wiring. Its saved patch/own files and SHA manifest are under disk4 cpfs-native-range-wire-esdajzj1/pending-fix-root-handoff. On restore, keep fix notes and two-Raft-Tx expectations for100/0/0, rerun old/new crash/full gates; only then freeze exact-ELF small A/B. No user approval is needed for authorized work.

2026-12-02 After the explicit NativeRange kernel commit, production weighted Meta should register placement->namespace only after both native domains exist. Preserve paired/HashiCorp and standalone registerPlacement behavior. Extend real Files old/new transaction/proof and all four SIGKILL windows (new pre-native full journal tail N, old N-1) before the frozen 3-pair small exact-ELF scalar/K8 diagnostic. No throughput claim before measurement; keep native Sync/quorum and old failure-prefix contracts.

2026-12-02 Next after the outer native/proof SIGKILL gate: private placement transaction-to-Sync interruption and complete corrected-fence product migration/rollback. Scalar optimization candidate is explicit opt-in mixed-native Authority journal grouping (retain each native Sync and quorum): preserve old Register/TransactBatch prefix semantics, clone virtual per-domain frontiers, all committed/Pending on group failure, no inline retry. Review before implementing. FUSE create+open remains another option but requires terminal-wait cancellation and retryable cleanup ownership first; neither candidate is measured or implemented.

2026-12-02 After the source/target fence fix, integrate the prepared native batch/proof four-window real SIGKILL test and run main-tree gates. Then bind the corrected target-engine fence to a complete product migration/rollback rehearsal. For default FUSE performance, verify optional create+open fusion with bounded cancellation terminal-wait first; parent getattr/setgid, two fresh admissions and all Sync boundaries must remain. Do not optimize Close again: its durable generation already avoids duplicate Sync.

2026-12-02 After the native batch/proof integration regression, add true SIGKILL/reopen at committed-before-native, native-Sync-before-Applied, consumed-proof-before-Publish and SDK-return boundaries. Do not drain cleanup or add Sync before the ACK-window kill. In parallel fix source/target engine ownership across migration fence, snapshot and legacy-compatible seed, with mixed-version voter admission. Continue investigating scalar/export latency; the 2.552213x SDK K8 result does not close it.

2026-12-02 NEXT: K8 same-ELF three-round diagnostic is validated (median 2.552213x over scalar), not formal qualification. Close the production RegisterNativeBatch placement->namespace + exact-proof three-voter and real SIGKILL/replay gap, then target scalar control/data costs with an isolated A/B. Do not widen K or lower durability. Historical old/current, cross-host, power loss and complete cumulative-record proof remain open.

2026-12-02 NEXT: request-local member snapshot gates pass; commit it, then run the already predeclared three 1k scalar/K8 rounds on the clean same ELF. Runtime GOMAXPROCS=2/GOGC=200 is fixed before execution; audit every stopped round budget before the next. Actual RF3/readback/journal evidence is required; do not infer proof-only or historical old/current speedup.

2026-12-02 NEXT: commit benchmark evidence fix independently, then request-local grant membership snapshot with full gates. Run the predeclared 3x1000 scalar/K8 alternating same-ELF diagnostic only after a clean commit and actual per-round record-budget audit. No K16 adoption or formal old/current qualification.

2026-12-02 NEXT (supersedes the appended K=16 plan): proof follow-up gates now pass; commit it independently. Then commit benchmark full-readback, actual K/capability accounting and disk2/disk4 path admission. Measure an explicitly declared small alternating matrix on the same clean binary under the 1M total file/record budget. K=16/cleanup expansion remain deferred. A request-local member-list snapshot is under independent review; no throughput gain is assumed.

2026-12-02 Next after the module-cache harness fix: rebuild and rerun the same-host K=8 A/B on disk2/disk4 with exact source/binary binding. The previous `2xf_jdri` run is INVALID because it failed before cluster startup on empty-HOME module downloads, not because of product behavior.

2026-12-02 Next after committing native placement ranges: rebuild the product, rerun the same-host K=8 whole-file A/B with exact source/binary binding, and split reported time into shared create range, RF3 preparation and final native range. Confirm every measured batched item actually used the batch capability rather than silent scalar fallback, and require full readback on both branches. Then measure whether the remaining bottleneck is the create range, final Raft range or data path before changing group commit. Keep `/data1`, user services, cross-host and physical power loss strictly out of scope.

2026-12-02 Next after committing concurrent batch preparation: instrument or measure the two serial Authority ranges and per-command native Sync inside one K=8 batch, then reduce the dominant cost without weakening quorum, RF3, Lease/Fencing/CAS or the per-caller durable-close boundary. At c=1 only work inside a batch can overlap, so a further gain requires fewer native Sync edges or a protocol change, not a TTL or cache. Re-run the same-host diagnostic and keep cross-host/power-loss OPEN.
2026-12-02 Next: full-gate and commit the K=1..8 whole-file final publication batch, then measure why the current product is ~15.50x slower than the legacy single writer. Extend the owned cluster harness with an explicit K=8 batch write action and full post-write readback on `/srv/compactfs-xfs/disk2|disk4`; run exact-ELF same-host loopback A/B of K=8 batches versus eight scalar `CreateDataWriteClose` calls at c=1 with real range counts, RF3 PUTs, failures, p50/p95 and durable-close evidence. Use the result to target the next serial Authority round only if the data shows it; keep quorum, RF3, CAS, Lease/Fencing and native Sync unchanged. Do not claim cross-host, physical power loss or formal old/current qualification.
2026-12-02 After the K=8 A/B: analyze stage latency and Authority range/fsync counts before the next change. If serial Meta rounds remain dominant, evaluate a bounded group-commit design that preserves one confirmation boundary per caller; do not lower quorum, RF3, CAS, Lease/Fencing or Sync, and do not treat client-side pipelining as durability. Cross-host, SIGKILL/reopen and physical power loss remain OPEN.
2026-12-02 Next after full-gating and committing the create/prepare fusion: bind exact-ELF three-pair c=1 A/B to its commit and parent, with the same SDK runner and fresh disk4 clusters; require the fused control request on every candidate c1 write, zero failures, RF3/cleanup PASS, 2/3 positive and paired median >=5%. Report control RPCs 3->2 separately from unchanged ranges/application commands/native Sync/RF3. Then pursue a single final-range deferred-create protocol or multi-file group commit only with explicit upload ownership, GC, duplicate-name, unknown-ACK and confirmation-granularity tests. Cross-host, SIGKILL/reopen, physical power loss and 20.54x remain OPEN.
2026-12-02 Next after committing durable-create snapshot reuse: build a valid exact-ELF A/B around the exact production output first, rather than reusing the INVALID create/prepare predeclaration that rejected legal c2 fallbacks. Keep c1 for per-write signature attribution and either use path-conditioned c2 stage evidence or explicitly declare fallback rows separately. Do not claim improvement from the invalid root. After that, pursue bounded multi-file group commit/one final range with explicit upload ownership, GC, duplicate-name, unknown-ACK, rollback and per-file `durable_closed` semantics. The immediate measured baseline decomposition is create ~1.96s, begin/prepare ~1.67s and final publish/Close ~2.33s over 1000 c1 files; reduce serial Authority rounds rather than fsync count.

2026-12-02 Next after full-gating and committing the durable-create direct snapshot: validate real Files begin/prepare saved lane behavior plus the concurrent-open generation race in normal/race, run the full repository gates, and record the older create/prepare A/B as INVALID without inventing candidate performance. A new A/B must bind the new commit and use corrected legal-fallback accounting. Cross-host, SIGKILL/reopen, physical power loss and 20.54x remain OPEN.


2026-12-02 Next after `9f99f424` and its full gates: predeclare and run a new exact-ELF three-pair c=1 smoke A/B bound to the proof-consumer commit and parent `7e675d67`, with identical SDK runner, 1000x64 KiB fresh disk4 clusters, zero failures, RF3/cleanup PASS, 2/3 positive and paired median >=5%. Explicitly count the removed final metadata read/Sync but keep the 3 control RPCs, 2 Authority ranges, 4 application commands, 3 native range Apply/Sync and 3 RF3 PUTs in the report. Do not reuse the entry-gate A/B result; cross-host, SIGKILL/reopen and physical power loss stay OPEN.

2026-12-02 Next structural performance candidate after create+lease and range merges: fuse create-with-lease and begin-prepare into one optional control request, reducing three serial client control RPCs to two while retaining two Authority ranges and all in-range Apply/Sync, RF3, lease/fence/CAS and quorum. A durable create with failed prepare/lost ACK must remain recoverable without replaying create or silently switching names. Predeclare a separate exact-ELF c=1 A/B only after full failure coverage. The larger deferred-create single-final-range protocol remains a separate design because it needs temporary upload ownership/GC and duplicate-name semantics.

2026-12-02 Next after the completed begin/prepare A/B (median +1.48%, below gate): reduce the remaining fresh read admission without changing the two required Raft write ranges. Audit and implement generation/lease admission inside the existing create and final mapping range prepares for only the explicitly weighted whole-file path, then prove stale generation/revoked lease produce zero proposals and old peers retain the dispatcher Gate. Require exact-ELF three-pair c=1 A/B; report fresh reads, Raft ranges, domain payloads, RF3 PUTs and native Sync separately. Keep 20.54x, cross-host, SIGKILL/reopen and physical power loss OPEN.

2026-12-02 Next: commit the generation-bound combined begin/prepare Gate reuse after its full normal/race/vet/pure-build gates passed. Then run a predeclared exact-ELF three-pair c=1 A/B against parent `24597564`, with the same candidate SDK runner on both sides, 1000x64 KiB on fresh disk4 clusters, actual non-canonical combined hits, zero failures, RF3/cleanup checks, 2/3 positive and paired median >=5%. Both products use the combined path; bind baseline `24597564` and candidate separately. Do not infer this Gate optimization's gain from the prior whole-file +11.93% result. Keep 20.54x, cross-host and power loss OPEN.

2026-12-02 Next: predeclare and run three exact-ELF c=1 pairs with baseline `ab640415` product and the committed whole-file candidate, using the same committed candidate SDK runner for both servers and requiring candidate `combined == requested`, baseline `ordinary_fallback == requested`, zero failures, RF3/cleanup PASS, 2/3 positive, paired median >=5%. Preserve Sync/quorum/RF3/CAS/lease/fence; keep SIGKILL/reopen, cross-host, power loss and any formal qualification OPEN.

2026-12-02 Next: make the measured `write` worker call `CreateDataWriteClose` and record actual `Path` counts in raw worker checks, then bind the exact baseline/candidate ELFs and run the predeclared three-pair c=1 A/B. Keep SIGKILL/reopen, cross-host, power-loss and any throughput claim OPEN until measured.

2026-12-02 Next after committed whole-file close: bind the benchmark write action to `CreateDataWriteClose` and run a separately declared exact-ELF three-pair c=1 A/B with zero failures and RF3/cleanup checks. Preserve one-shot final ACK handling, bounded exact close tombstones, retained close-pending handles and original Sync/quorum/RF3/CAS/lease boundaries. SIGKILL/reopen, cross-host, power-loss and any throughput claim remain OPEN until measured.

2026-12-02 Next performance step: create-with-lease measured median +3.34% is below the 5% adoption gate. Continue with the isolated whole-file path that removes final `file.sync`/`file.close` serialized control requests while retaining server fresh Sync/Close, RF3, lease/fence/CAS and quorum. Require enough mechanism and failure coverage before a new predeclared three-pair A/B; keep the optional create+lease path, 20.54x gap, cross-host and power loss OPEN.

2026-12-02 Next performance gate: commit actual-path counters, rebuild exact baseline `ab640415` and candidate HEAD, and run the declared three-pair c=1 smoke on fresh disk4 clusters. Require measured candidate writes to be accounted by actual `create_data_with_lease_files`; do not infer the path from capability. Prior seed-EAGAIN and c2-EAGAIN runs remain INVALID. Require 2/3 positive, paired median >=5%, zero failures, RF3/cleanup success, report durable Raft ranges rather than application-command reductions, and retain 20.54x/cross-host/power-loss OPEN.

2026-12-02 Next performance gate: commit the cleanup-pressure fallback, rebuild exact baseline `ab640415` and candidate HEAD, and rerun the fixed three-pair c=1 smoke on fresh disk4 clusters. The prior seed-EAGAIN and c2-EAGAIN runs remain INVALID. Verify actual measured files do not fall back unexpectedly, require 2/3 positive, paired median >=5%, zero failures and RF3/cleanup success, and report durable Raft ranges (about 3->2) rather than a false application-command drop. Keep Sync/quorum/RF3/CAS/lease/fence, 20.54x, cross-host and power loss OPEN.

2026-12-02 Next performance gate: commit the seed-scope correction, rebuild exact baseline `ab640415` and candidate HEAD, verify every measured write's `create_data_path`, and execute the predeclared three-pair c=1 smoke A/B on isolated disk4. Require at least two positive pairs, paired median >=5%, zero failures and RF3/cleanup success. Report the proven drop in durable Raft ranges/proposals (about 3->2 per file), not a false Authority application-command reduction. Keep Sync/quorum/RF3/CAS/lease/fence boundaries and the 20.54x, cross-host, power-loss limitations OPEN.

2026-12-02 Next after the same-host product-fence CLI gate: execute the same operator-shaped fence/status/clear scenario across separate physical hosts and, separately, rehearse a HashiCorp rollout executor/rollback. Keep this completed netns result scoped to one host; it does not qualify cross-host partitions, power loss, Auth migration control, external drain, or weighted WAL/native conversion.

2026-12-02 Next after the create+writerlease poison fix: finish full normal/race/vet/pure-build gates and commit the isolated candidate. The parent may then run a predeclared three-pair c=1 A/B bound to that exact commit and require real app commands/completed file to fall; this mechanism alone has no throughput claim. Add a broader restart/replay integration proving a process-sticky indeterminate poison reconstructs the native namespace prefix and never reuses the uncertain name, then audit remaining direct/session mutation gates. Keep RF3/Sync/quorum/CAS/lease/fence boundaries, cross-host, power-loss, HashiCorp production rollout and the 20.54× gap OPEN.

2026-12-02 Next after the +6.11% median begin_prepare A/B: the remaining c=1 cost is four Authority commands (create, acquire, placement, mapping), not RPC count. Implement the next real command reduction: first-write create + writerlease Acquire in one ordered range, or create-time lease attachment, without changing Sync/quorum/RF3/CAS/lease semantics. Predeclare a three-pair c=1 A/B and require a real app-commands/file drop; keep 20.54×, cross-host and power-loss OPEN.

2026-12-01 Next after merged placement+namespace range (measured +2.65% median, below the 5% gate): reduce per-file Authority commands further. `direct.begin`+`direct.prepare` only merges control RTT and previously measured +4.993%, so do not repeat it. The remaining natural merge is first-write `CreateData` namespace create + writerlease Acquire into one ordered range (or an equivalent create-with-write-lease capability), followed by the already-merged placement+mapping commit. Keep RF3 receipts, lease/fence/CAS, native Sync, Applied watermarks, `确认即持久` and fail-closed prefixes unchanged; require a predeclared c=1 A/B with real app-command reduction. Keep the 20.5× gap and cross-host/power-loss qualification OPEN.

2026-12-01 Next: reduce the per-file serialized Meta rounds that dominate c=1 write latency. fsync halving measured no benefit and client-side `file.sync` skipping is barred by the shared inode handle. Wire Files begin+prepare (and placement+namespace where legal) into one bounded ordered Raft range, keeping RF3 receipts, lease/fence/CAS, native Sync, Applied watermarks and fail-closed prefixes unchanged. Require a predeclared c=1 A/B with a real drop in app commands per completed file; keep the 20.5× gap and cross-host/power-loss qualification OPEN.

2026-12-01 Next: run a real product-binary rollout rehearsal from isolated disk4 bundles, then implement the offline migration executor and rollback evidence. Both weighted and HashiCorp all-voter capability gates now fail closed; do not claim cross-host or power-loss qualification.

2026-12-01 Snapshot-v2 fence metadata/restore is implemented and old payload compatibility is tested. Next priority is an explicit all-voter command capability gate before rollout, then a real product-binary MigrationRollout rehearsal with external drain/fence and leader loss. Preserve same-host-only scope; cross-host, physical power loss and weighted WAL/native conversion remain OPEN.

2026-12-01 Snapshot-v2 remains the next snapshot item: current public fence gate now reports `ErrMigrationFenced` deterministically, but CPFSAIM1/weighted payloads still cannot encode replicated fence state. Add a versioned snapshot format and restore/compatibility tests before allowing fenced snapshot capture. Keep mixed-version capability, product-binary rollout, operator drain/fence, cross-host and power-loss OPEN.

2026-12-01 Leader-kill fence evidence is bound to `2f324582`; next implement snapshot-v2 fence metadata/restore and an explicit all-voter command capability gate, then exercise the product-binary MigrationRollout path. Preserve same-host-only scope and keep cross-host/power-loss OPEN.

2026-12-01 Same-fence migration retry now fails closed without fresh quorum/leader/exact-cut/native-watermark proof; keep the new netns negative bound to same-host behavior. Next rollout step remains a real operator-shaped drain/fence/leader-loss rehearsal; weighted WAL/native conversion, cross-host and power-loss stay OPEN.

2026-12-01 Public first-start seed rollback now has local coordinator coverage; next is an operator-shaped rehearsal with real external drain/fence and leader loss, keeping synthetic local proof separate from production conversion. Weighted WAL/native and cross-host/power-loss remain OPEN.

2026-12-01 Keep Authority network convergence evidence bound to exact aggregate and per-domain applied cuts. The real netns result remains same-host only; next priority is operator drain/fence/rollback rehearsal and weighted WAL/native conversion, not cross-host inference.

2026-12-01 Keep the Files envelope-size cache bound to the current upload-window identity and preserve canonical request-size regression tests. Do not turn this local preflight reduction into a formal throughput or old/current qualification; next performance work still requires a declared, within-budget real workload. Operator drain/fence and cross-host/power-loss Authority evidence remain OPEN.

2026-12-01 Next: use the current first-start completion gate and same-host netns evidence to rehearse operator drain/fence/rollback with leader loss and held followers. Preserve the explicit same-host limits; do not claim cross-host, power-loss or weighted WAL/native conversion.

2026-12-01 Next: exercise the first-start completion gate through operator drain/fence and rollback rehearsal, including leader loss while followers remain held. Preserve the at-least-one leader completion rule, strict validation of existing markers, timeout fail-closed behavior, and all-member offline inventory proof; do not require follower markers or claim weighted WAL/native, cross-host or power-loss evidence.

2026-12-01 Next: exercise the durable attempt/completion gate through operator drain/fence and rollback rehearsal. Keep staged coordinator receipt timing, per-member sidecar digest checks, and complete applied-prefix proof fail-closed; do not claim weighted WAL/native conversion, cross-host or power-loss from same-host tests.

2026-12-01 Next: wire the now-validated first-start readback into receipt-aware per-member restore and rollback rehearsal; preserve the completed-marker/static-evidence split, and do not reinterpret weighted WAL or claim cross-host/power-loss from the loopback three-process test. Performance audits found no safe fixed/raw shortcut; keep Sync/quorum/RF3/Lease/CAS intact.

2026-11-30 Next: run real three-process first-start activation with the new one-time source-cut readback and later-term write/re-election regression. Then continue receipt-aware per-member restore, operator drain/fence, and rollback rehearsal; do not reinterpret weighted WAL or call same-host evidence cross-host/power-loss.

2026-11-30 Next: implement receipt-aware per-member restore under existing HashiCorp apply ownership, with native participants and quarantine/rollback; keep the explicit receipt gate and never reinterpret weighted WAL.
2026-11-30 Next: wire the validated conversion receipt into a receipt-aware per-member HashiCorp restore only after a new implementation/negative matrix. Keep target Authority identities local, restore CPFSAIM1/native under existing apply lock, quarantine on any member failure, and retain old weighted source/fence for rollback. Do not copy weighted authority.db or WAL.
2026-11-30 Next: implement only the bounded weighted→HashiCorp non-empty WAL/native conversion receipt plan; do not reinterpret weighted term/index/WAL or copy weighted authority.db into multiple target members. Preserve fresh-seed compatibility and fail closed on fence, membership, CPFSAIM1/native manifest or per-member inventory drift. Cross-host/power-loss remain external.
2026-11-30 NEXT: finish the Files CDC batch commit with vet and pure-Go build, then preserve the frozen source/test receipts. Do not run the over-budget six-case CDC A/B; if a smaller exploratory case is considered, predeclare a fresh record budget and label it non-formal. Revisit formal old/current qualification only after the cumulative 1M guard permits it. Fixed 4KiB command reduction, online rebuild, operator drain/fence, HashiCorp production engine rollout, cross-host and physical power loss remain open.

2026-11-30 After completed placement PublishBatch kernel, implement first real Files/SDK consumer only for multi-leaf CDC windows: <=64 and byte-bounded missing uploads allPUTs joined→renew→single publish_batch page→validate whole ordered canonical response→manifest→original separate mapping/expiry/Lease/CAS admission. Static optional capability immutable on reconnect; oldpeer scalar chosen before newRPC, no fallback/replay once sent. Fixed raw4KiB/fixed Append cross-window keep original lane. Then freeze full QA/source and new bounded A/B budget starting820180; formal20× gap/other acceptance remain OPEN. See [publication batch](../../docs/placement-publication-batch-20261130.md).

2026-11-30 Use CPU evidence for the next concrete implementation: review actual Raft/Apply/bbolt/RPC work and safe independent production consumers of explicit mixed TransactBatch. Do not revive rejected candidates or merge causal CreateData→later WriteAt, advance lease TTL/range, elide Sync or cache quorum. Freeze any new bounded screen before execution with cumulative prior820180 and all physical/logical/observation counts; formal20× gap/migration/physical remain OPEN. See [CPU evidence](../../docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 After explicit mixed TransactBatch kernel, actual production group-commit needs a caller with complete independent planning/ownership; current CreateData→later WriteAt/Acquire is causal and cannot transparently merge. Next performance evidence is bounded real Meta/Data CPU profiling (not default1000-file smoke), with conservative prior786144 plus all new files/physical/logical/profile observations; freeze complete upper before execution, do not revive rejected candidates. Preserve full Sync/quorum/RF3/fencing. Operator migration/rollback, formal old/current and physical qualifications remain OPEN.

2026-11-30 Next actual implementation is explicit single-caller mixed-domain Authority TransactBatch: independently planned original entries, original term-bound Raft range, ordered scalar native Apply/Sync, indeterminate prefix failures. It cannot transparently merge causal CreateData→later WriteAt/Acquire, and is not yet a production consumer or throughput improvement. Preserve rejected RPC/core/lock candidates; future diagnostic cumulative budget starts747284, cap1M. Operator migration, formal performance and physical qualifications remain OPEN.

2026-11-30 Next independent implementation: writer-owned bounded RPC encoder for locally marshaled canonical payload, exact wire JSON/HMAC/seq/size/deadline/cancel/retirement oracle and fallback. Core single-check stays NOT_ADOPTED. Freeze new correctness/source before a newly declared small diagnostic matrix, carry prior599310 in1M cap; preserve original core matrix/gates and all raw evidence. No throughput claim yet.

2026-11-30 After complete Auth native local recovery, bind core nohistory single-CAS candidate to this final clean baseline; freeze complete QA inputs, run full required checks and fixed3pair screen under1M additive budget, original thresholds unchanged. Operator per-service cuts/fencing, complete migration/rollback, formal performance and physical qualifications remain OPEN.

2026-11-30 Producer mapping plus sparse-WAL recovery now pass real runtime/cold-reopen. Next rebind frozen Auth native SnapshotParticipant to this completed baseline and run default full process normal/race; then bind core nohistory CAS candidate for full QA and fixed3pair A/B. Keep formal/migration/operator/physical OPEN.

2026-11-30 Next rollout step: exercise the new durable hold/release through real three-process first-start seed/readback and operator drain/fence positive/negative evidence. Keep release no-replace and all-member promotion fail-closed; do not infer weighted WAL conversion, cross-host or power-loss evidence from this local gate. See [first-start preflight](../../docs/migration-rollout-first-start-preflight-20261130.md).

2026-11-30 After independent sparse-WAL fix, rebase producer-map candidate and rerun actual three-process runtime InstallSnapshot+cold reopen, then Auth native combination. Rebind nohistory external-commit CPU candidate to final baseline for full QA and fixed A/B; none currently grants throughput or complete migration qualification.

2026-11-30 Meta long-generation activation repair integrated after Auth policy commit. Continue native Auth snapshot real recovery/negative gates and safe write-path optimization; formal ~20× gap/cumulative oldcmp budget, complete migration/operator fence and physical qualifications remain OPEN.

2026-11-30 After Auth namespace-policy fix, continue isolated Auth native SnapshotParticipant validation (ahead native/tail recovery, missing/conflicting tail negatives, runtime restore). Separately integrate bounded Meta activation reason regression; formal ~20× gap and cumulative oldcmp budget remain OPEN.

2026-11-30 CORRECTION to the previous next-step request: do not execute3×(1k,10k) at the new HEAD; mandatory cumulative floor1,031,097 already exceeds1M. A narrower declared matrix requires a new complete upper-bound plan, cannot close the original scope, and must not change defaults or old evidence. Continue performance work with all Sync/quorum/RF3/Lease/CAS intact. Same-request publish+namespace pre-encoding is unsafe because it advances post-publication expiry admission; shared Handle Sync generation reuse already exists. Auth native snapshot implementation is ongoing only in disk4 isolated worktree, not adopted. See docs/old-singlewriter-cumulative-budget-20261130.md.

2026-11-29 Release/acquire optimization passed and is wired only for weighted Files. Next performance step: rebind formal old/current 3×(1k,10k) to the new clean commit, then target remaining direct.begin/publish_commit serialized work from new evidence. Preserve original Sync/quorum/RF3/Lease/CAS and rejected-candidate history; migration drain/fence/WAL-native, online rebuild, cross-host and physical power loss remain OPEN.

2026-11-29 Next performance step is Files bounded cleanup-batch ownership transfer into AcquireAfterRelease (isolated implementation ongoing), then frozen three-pair c1/c8 full-readback A/B and actual command accounting. Plan: disk4 cpfs-release-acquire-screen-20261129.DTazGk/plan.json; no samples run yet, no thresholds may change after running.

2026-11-29 TLS preflight is a startup correctness step. Next performance implementation is the bounded AcquireAfterRelease kernel using existing v1 Remove semantics; Files ownership wiring and matched end-to-end A/B remain separate required work. Do not claim the 20× gap fixed.

2026-11-29 Before migration rollout, target manifests must still be published and verified per member; ordinary already-materialized multi-member HashiCorp runtimes intentionally retain shared `raft:<GroupID>` fallback. Current Auth/Meta product gates pass after the corrective removal of the over-strict guard; continue WAL/native conversion, operator drain/fence and per-member serving proof.

2026-11-29 Authority netns/veth evidence is rebound to HEAD `917ee031`; next network step remains real operator drain/fence or a genuinely cross-host environment. Keep weighted WAL/native conversion and physical power-loss OPEN.

2026-11-29 Next HashiCorp rollout work still publishes and verifies per-member target manifests for migration directories; ordinary materialized multi-member runtimes retain the shared PeerNodeID fallback. Continue with real per-member operator drain/fence and readback; do not infer WAL/native, cross-host or power-loss evidence from local identity checks.

2026-11-29 Auth product stale-live writer negative control is now covered for HashiCorp netns; next network work remains real operator drain/fence or an actual cross-host environment. Keep WAL/native conversion and physical power-loss OPEN.
2026-11-29 Next rollout work remains real operator drain/fence and per-member production start/readback. Start-attempt v3 now also rejects impossible phase/marker combinations and infers the historical marker for legacy target/serving state; it only prevents duplicate Start after an ambiguous crash and does not prove service state or replace operator confirmation.
2026-11-29 Next rollout work remains real operator drain/fence and per-member production start/readback. Auth quiesce proof sequence is now bound to the Authority `DomainApplied["auth"]` watermark; this local gate does not provide cross-host, WAL/native conversion or power-loss evidence.

2026-11-29 下一步网络证据已补 Meta HashiCorp 产品 live stale writer：旧 leader 不杀进程重连后的第一笔 direct 写必须 fail-closed，之后再 catch-up/readback。继续只做同宿主 netns/veth 或真实 operator drain/fence；不得把它外推为跨机、掉电、WAL/native conversion 或默认 engine 切换。见 `docs/meta-hashicorp-live-stale-netns-20261129.md`。

2026-11-29 性能下一步只能做 server-side 分段 matched A/B，或先设计带 prepared owner/失败回收/Lease/CAS 重验的完整锁外路径；不得用 Gate cache、TTL 或跨请求 proof 旁路 fresh quorum/fencing。当前热点审查未找到安全微优化，20× gap 保持 OPEN。

2026-11-29 Next rollout step is per-member production start/readback with real operator drain/fence evidence. The new target proof v3 only closes the local post-start `raft.db` inventory false rejection; weighted WAL/native conversion, cross-host and power-loss remain OPEN.

2026-11-29 下一独立 Authority 小步：复核 HashiCorp target runtime 的全成员身份与证书 pin 后，再继续 per-member bundle/operator drain-fence；本步只在 Node.Open 前 fail closed，不扩展 WAL/native conversion、跨机或掉电结论。

2026-11-29 Current network evidence now includes Authority, Auth product and Meta product netns/veth gates; next work remains operator drain/fence and a genuinely cross-host environment. Keep WAL/native conversion and physical power-loss OPEN.

2026-11-29 Next network step remains production rollout/operator drain-fence and, separately, any cross-host-capable environment. The per-run netns token only fixes test repeatability; do not broaden the current same-host normal/race evidence.

2026-11-29 Keep the direct snapshot version reuse under regression watch; do not treat its local ~7.8% micro-screen as end-to-end qualification. The next performance work still needs server-phase matched A/B around direct.publish_commit/files.gate_wait while preserving Sync/quorum/RF3/Lease/CAS. HashiCorp WAL/native conversion, operator drain/fence, cross-host and power-loss remain open.

2026-11-29 下一独立步：把 `starting` resume 的 fence 证据复核与 per-member target bundle/真实 operator drain-fence 正负向编排继续接上；当前修复只保证本机 durable intent 遇证据篡改时 fail closed，不改变 WAL/native conversion、跨机、掉电或性能资格。性能仍不得恢复 client-local Sync/Fsync proof。

2026-11-29 Netns evidence is now bound to `21c41a95`; next work remains operator drain/fence and per-member rollout, with no cross-host or power-loss inference.

2026-11-29 下一步性能只能设计 server-side generation/probe 或 matched server-phase A/B；不得恢复 client-local per-handle Sync/Fsync proof。跨 writer shared Handle、quorum/RF3/Lease/Fencing 和正式性能口径保持不变。

2026-11-29 Next evidence step is now bound to current HEAD `9c6474316bcf`: retain the Authority netns normal/race gate results (1.47/1.15s majority, 17.05/16.89s read admission) as same-host evidence, then continue operator drain/fence and per-member bundle work; do not infer cross-host or production cutover.

2026-11-29 live source seed process readback 已闭合本机组合边界；下一步仍是把 per-member bundle 接入真实 operator drain/fence positive/negative 与 production rollout executor，随后才可讨论 WAL/native conversion。性能继续私有 server-phase A/B，不改 Sync/quorum。

2026-11-29 已补 live stale leader rejoin fail-closed：旧 HashiCorp Authority 进程在替代 leader sequence 3 提交后保持存活，veth 恢复后的第一次写被拒且无新 sequence；下一步仍是 source fence→per-member Authority/native bundle 与真实 Node.Start readback，再做 operator drain/fence 正负控。性能只继续私有 server-phase A/B，不改 Sync/quorum。

2026-11-29 old/current qualification 已绑定当前 HEAD；下一性能步只能做私有 server-phase instrumentation 与 matched A/B（direct.begin/publish_commit 的 RPC、Store.Publish、Authority proposal/native Sync 分段），保持原 5% 且 2/3 正向门槛，不复活已拒绝候选；同时继续逐成员 Node.Start/operator fence。

2026-11-29 下一独立步：继续 source fence 后逐成员 Authority/native bundle 与真实 HashiCorp Node.Start readback，再做 operator drain/fence positive/negative；当前 rollout Step 回归仅本机 gate，不是跨机/掉电或 WAL conversion 资格。
2026-11-29 下一独立步：继续 source fence 后逐成员 bundle 与真实 Node.Start readback，再做 operator quiesce/fence positive/negative；当前 CLI e2e 不证明 WAL/native conversion、跨物理机或掉电。

2026-11-29 下一独立步：完成真实 `migration-authority-seed prepare` CLI positive/negative 回归（weighted membership、fresh seed、quarantine），再继续 source fence 后逐成员 bundle 与 Node.Start readback；planner 修复不等于 WAL/native conversion 或 operator drain/fence。

2026-11-29 下一独立步：做真实 `migration-authority-seed prepare` CLI positive/negative 回归（weighted sidecar、三成员 fresh state、Node.Start readback、失败 quarantine），并验证 rollout 缺失/篡改证据不会触发 Stop；随后继续完整 operator quiesce/fence 编排。性能 20.5397× 差距另行处理。
2026-11-29 fresh HashiCorp 多成员 state seed 已绑定 source durable MigrationFence/quorum barrier，并保留 initializing/quarantine/no-replace 边界；下一步必须补 source 成员集合证据、逐成员 Authority/native bundle、operator drain/fence 和真实启动 readback。它不等价于 weighted WAL 转换，跨物理机/掉电仍 OPEN；性能方面不旁路 fresh Gate、quorum、Sync 或 RF3。

2026-11-29 阶段诊断未产生安全可合入的吞吐优化：继续按优先级审查 HashiCorp Authority 生产切换（engine open/snapshot/成员接线、离线迁移 executor/rollback），再选有完整确认边界的 publish/namespace 优化；不复活已拒绝 Gate/piggyback 候选。

2026-11-29 下一步根据 T 阶段 union 设计最小安全优化：先拆 direct.publish_commit 的服务端提交等待与 files.gate_wait 的共享 gate 边界，保持 quorum、持久 Apply、native Sync 和 Lease/Fencing；不恢复已拒绝 piggyback 候选，不把 loopback diagnostic 当资格。

2026-11-29 不追加piggyback样本或恢复近门槛候选；下一步优先拆direct.begin/publish_commit实际服务端同步事务/RPC子阶段。T私有probe尚非主树优化，按独立来源和实际测试决定后续，保留原矩阵/阈值/预算、Sync/quorum/RF3及所有旧FAIL。 见[拒绝记录](../../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-29 D诊断报告本步主树六QA已全部退出0，接续审阅提交；下一性能工作优先细分direct.begin/publish_commit实际RPC服务端阶段，并独立冻结候选与真实A/B，不能从RPC墙时猜Sync成本。私有probe不进生产、不重跑D样本；其他worktree候选尚未采纳，Sync/quorum/RF3/原门槛与20.5397倍OPEN保持，见[报告](../../docs/multiwriter-writepath-phase-diagnostic-20261129.md)。

2026-11-29 先审阅提交离线journal工具；后续性能候选以实际同步/RPC诊断和新来源绑定决定，完整链/native marker替代不成立的scalar Tx门槛，Tx仅观察。保留原矩阵/阈值及所有旧FAIL，不因新读者改写资格或追加旧样本，见[报告](../../docs/multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 native checkpoint候选已按原c1门槛拒绝并完整撤回，不追加样本或复活近门槛候选。0e27357后最终恢复六QA已通过；本步拒绝记录提交后，独立合入完整journal/DomainApplied/native marker只读验证工具；D私有SDK两case诊断在源码/ELF/容量冻结和真实目标测试后执行，定位API/RPC/三PUT区间，不能将跨进程/重叠累计当wall份额。保持Sync/quorum/RF3、原失败与全部OPEN。 见[拒绝记录](../../docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 core 创建夹具修复完成，合入后冻结最终主树并完成 native checkpoint 候选撤回后的恢复验证；隔离树六QA不回填旧full FAIL。原固定screen拒绝结果、矩阵、阈值与raw不改，不追加样本或复活候选，见[报告](../../docs/core-create-publication-fixture-20261129.md)。

2026-11-29 借用规划候选不再采纳；先提交保留测试与拒绝报告，下一独立优化定位实际同步事务路径，并为既有合法range Apply建立正确验算模型。保持原矩阵/门槛/预算和Sync/quorum/RF3，不复活借用/R/U候选；条件checkpoint尚未实施，无新性能资格，见[报告](../../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC 独立17QA、实际ELF/源码及资源切点审核已完成，下一步审阅提交/合入；随后为保留的Acquire测试与拒绝报告重新绑定恢复验证，不能用新RPC QA覆盖原screen或acdf full FAIL。性能继续实际同步事务路径，保持原矩阵/门槛/Sync，不复活R/U，见[报告](../../docs/rpc-response-retirement-20261129.md)。

2026-11-29 先独立审阅提交并合入Files夹具修复，再从包含修复的最新干净提交重建/冻结性能baseline与candidate，重绑micro机制准入及完整17QA后才可执行原12case矩阵。新screen隔离目录已准备但尚无plan冻结/Go执行；保留旧QA FAIL、原阈值/预算和全部失败，勿静默复用490比较，见[报告](../../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 下一步先实现/验证scalar Acquire只读规划免clone，再按原预声明三对c1/c8门槛筛选；未过即撤回候选，不用micro或近阈值凑PASS。 见[实现与证据](../../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap correctness本步完成：真实三反例/三机制负控、normal/race各80PASS、17QA/四实际ELF/八网络门禁和18项47引用独立审计均已绑定。下一独立优化优先真正weighted串行同步事务路径，需新实现/声明矩阵/真实实测，保留native edits+marker原子性、quorum/Sync/Apply/取消/重放恢复；不恢复已拒R/U、flat decoder或调门槛凑性能PASS。HashiCorp Bootstrap交错尚未定向覆盖，后续先独立审查/真实复现，不称已确认缺陷；20.5397倍差距继续OPEN。 见[本步记录](../../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 decoder候选已按真实c1门槛撤回，不再用micro提速推导文件吞吐；优先定位weighted串行同步事务路径。下一独立正确性步先真实复现Bootstrap三个静态计划case：旧零cut在前FSM完成/重激活后恢复、标量相同但committed Apply仍在途、activation callback内正常seed；再决定guard修复，不能用Active-only或持apply锁等quorum破坏正常启动。原proposal/quorum/Sync/重放保持，R/U等拒绝候选不恢复；3case尚未实现/实测。 见[筛选与后续](../../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 下一步继续weighted真实写路径优化。只读新线索为command_codec.go合法raw Entry仍完整Token扫描再typed Decode；weighted生产写入继续encodeLegacyCommand，因此可独立实现“仅合法flat Entry成功的单遍typed快路径，异常/envelope回旧严格decoder”，配兼容差分/重复字段/EOF负控及完整QA，收益必须新声明matched A/B验证，不预承诺5%或解决20.5397倍。不得恢复旧near-5/Acquire/native-first候选、跳Sync或修改既有原证据。Hashi本步没有端到端资格。 见[实现与真实验证](../../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 8cd3639正式3×(1k/10k)已通过证据链，下一步独立实现Hashi读准入只去掉紧邻真正ReadBarrier前的冗余VerifyLeader：保留新durable LogBarrier/多数派/真实FSM future及View末尾term/Active/apply锁；补still-Active多数派隔离读、已释放gate的FIFO/取消/Close、migration install/clear失败不改fence。写入/activation/snapshot Verify不动。weighted单写者20.5397倍差距、真正多command/native串行优化及Hashi WAL/native迁移仍需继续。 见[正式对比记录](../../docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 下一步先绑定本次提交的正式old/current 3×(1k/10k)复验，保持声明矩阵/verifier/provenance，继续定位单Writer实际成本。新fresh Gate cohort仅c8同宿主诊断收益，c1仍−0.2645906961%；当前Data独立inode无可直接合并Sync，目录generation/inventory batch已存在，若新增pack必须独立版本/迁移/兼容与ACK持久边界。不得恢复旧near-5候选或调门槛凑PASS。 见[实现与实测](../../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 下一独立步定位Data immutable对象owned FD上的真实Sync合批机会；每caller必须等覆盖自己data+index durable后才ACK，保留错误/取消/重开与SIGKILL负控，不允许关Sync或用本机锁冒充分布式一致性。Files range screen本轮c8中位4.9902600961%未达原5%已撤回，禁止调窗口/门槛或重跑挑样本凑PASS；未找到安全点不得补猜测收益。 见[筛选记录](../../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 下一步接 Files 实际 Acquire collector：窗口必须在 Authority gate/Server.mu/File.mu 外；用既有 pending 仅作本机收集 hint，绝不能作为 distributed fencing。绑定所有 caller取消、unknown exact cleanup/Close join/有界预算；证明cohort>1与Authority Tx减少，再按预声明矩阵/门槛跑真实三Meta+RF3 matched A/B。当前显式range Apply已实现，尚未宣称整体提速。见 docs/authority-wal-range-apply-20261128.md。

2026-11-28 下一独立实现聚焦真正application command/transaction合批：FD已定位Authority+WAL 99,318成功fdatasync/1000写包络，不能再用freelist字节或namespace后台timer代替主要路径。先精确绑定committed command与安全prepare/stage owner，再做有界实际批接线、失败/重放/取消负控与当前HEAD真实A/B；已撤回native-first/cohort不得直接恢复或沿用旧资格。

2026-11-28 下一独立步按本轮role证据追Meta具体DB/FD：真实进程strict窗口successful pwrite/Sync计数，保留全部确认边界，再选能被负控与真实A/B验证的优化。仅本轮Meta sampled write_bytes约94%，不能把历史聚合补归因、把CPU份额当wall等待或重开已撤回候选凑PASS。

2026-11-28 下一独立步补benchmark ProcSampler的有界分进程角色/PID/starttime I/O起止证据，保留原聚合算法与历史raw，实跑一次同边界真实写后按主要角色追踪具体DB的pwrite/Sync。旧样本无PID明细，不能补造归因；先别再套freelist或猜32MiB预分配/全map。

2026-11-28 下一独立步选 weighted Raft bbolt NoFreelistSync 的写放大诊断：保留NoSync=false/NoGrowSync=false、事务与quorum；先补旧默认→新→旧默认重开、碎片复用与SIGKILL边界，必须实测Sync与真实A/B。不得把源码不对称/2.3GB聚合I/O直接归因或称提速。

2026-11-28 当前优先级按用户转为实际性能优化/修复。读票bounded batch已通过3对真实A/B；下一独立步审实现fixed/raw完整窗口begin+prepare同控制RPC，必须保留两阶段fresh Gate、durable Acquire、RF3/Sync/Apply/CAS与晚失败/丢ACK不重放；旧可行性审查尚无实现，不得以读取收益关闭写入差距。

2026-11-28 下一步优先：将只读 fresh staging evidence 接入离线 migration manifest/executor 的显式 preflight，但保持多成员 weighted WAL/native conversion 无实现时 fail-closed；之后继续真实 netns/跨宿主可行性和 operator drain/fence 证据。
2026-11-28 下一步先完成 fresh staging payload digest 的完整 root gate 与独立 commit；之后继续只读 fresh-state validator、source membership/quorum proof 和 multi-member WAL/native executor/rollback/operator fence。

2026-11-28 下一步先完成 executable identity recheck 的完整 root gate 与独立 commit；之后继续 fresh HashiCorp staging 的 payload digest、source membership/quorum proof、WAL/native executor 和真实 operator fence。

2026-11-28 下一步先完成 live CPFSAIM1 capture 的完整 root gate 与独立 commit；之后继续 source weighted membership/quorum proof、HashiCorp 多成员 WAL/native executor、逐成员 phase/rollback 和真实 operator fence。

2026-11-28 下一步先完成 image-aware prepared preflight 的完整 root gate 与独立 commit；之后继续实现受 source membership/quorum proof、逐成员 durable phase 和 rollback 约束的 HashiCorp fresh staging，不能把 neutral payload 直接当 WAL 转换。

2026-11-28 下一步先完成 pre-start fence evidence 的完整 root gate 与独立 commit；之后继续 source weighted membership/quorum proof、HashiCorp 多成员 WAL/native executor、逐成员 durable phase、rollback 和真实 operator drain/fence，不能把本机 evidence gate 当跨机资格。

2026-11-28 下一步先完成 CPFSAIM1 artifact 的完整 root gate 与 commit；之后才能把 artifact 作为 fresh HashiCorp staging 的输入，仍需 source weighted membership/quorum proof、逐成员 durable phase、rollback 演练与真实 operator drain/fence，不能把 sidecar 当 WAL 转换或生产切换授权。

2026-11-28 fencing resume source preflight 已闭合一个本机 crash window；下一步仍是多成员 HashiCorp WAL/native executor 和真实 operator drain/fence，target_confirming 前置校验需尊重启动期 raft.db 合法变化，不要把本地检查升级为跨机/掉电证据。

2026-11-28 formal current 3×(1k/10k) verifier PASS now binds the 0.04853 10k-write current/legacy ratio. Treat this as the measured durable-path gap; continue HashiCorp multi-member WAL/native executor and operator drain/fence, and only consider a candidate with a new real A/B that keeps the confirmation contract.

2026-11-28 pprof diagnostic confirms the remaining cost is durable Raft/bbolt/RPC/JSON work, not a proven removable lock. Do not skip Sync/quorum or introduce implicit group commit; continue the multi-member HashiCorp WAL/native executor and operator drain/fence boundary, with a real A/B only after a candidate preserves the confirmation contract.

2026-11-28 fence evidence crash-resume 已闭合；下一步继续做 full root gates，并审查跨服务 Meta/Auth/native drain 的真实 operator lifecycle，不能把同 fence 重试升级成跨机 fencing。

2026-11-28 下一步先完成 stopping-resume preflight 的 cmd/cluster normal/race、root full/vet/build，再继续审查 fence evidence crash recovery；不要把本地 rollout 重试保护写成完整 operator fencing。

2026-11-28 RAID5/EC 不同对象 Repair 并发证据已补齐；后台全量重建仍需要新的进度/所有权/代际/失败恢复协议，不能用该测试冒充。

2026-11-28 commit probe range-read 优化已完成并保留原确认边界；下一步仍需真实 E2E profile/A-B 才能判断是否命中主要成本，不能把局部事务减少写成正式吞吐。

2026-11-28 weighted Auth netns/veth gate 已闭合同宿主默认引擎多数派缺口；下一步仍是 HashiCorp 多成员离线 WAL/native 转换、operator drain/fence、跨机网络与掉电证据。不得把本门禁升级成跨机或生产切换资格。

2026-11-28 target manifest publication redirect is closed with a
fail-closed ancestor walk. Continue the offline multi-member WAL/native
executor and operator drain/fence boundary; local path guards are not
migration or cross-host/power-loss qualification.

2026-11-28 target-state quarantine path redirect is closed with a
fail-closed ancestor walk. Continue the multi-member WAL/native executor and
operator drain/fence boundary; do not turn local path safety into migration or
cross-host/power-loss qualification.

2026-11-28 source-transfer preflight now rejects known-bad HashiCorp member
state before stop/fence while retaining the post-fence race check. Next keep
the offline multi-member WAL/native executor and real operator drain/fence
boundary explicit; do not treat this local preflight or same-host rehearsal
as cross-host/power-loss evidence.

2026-11-28 当前 product netns gates 已绑定 source `1c7050e` 并清理 disk4；下一步
仍是多成员 WAL/native executor 与 operator drain/fence，不能把同宿主 product
PASS 写成跨机或掉电资格。

2026-11-28 当前 `fdfa36b` 的 HashiCorp Authority netns gate 已重绑并清理 disk4；下一步
仍是离线多成员 WAL/native executor 和真实 operator drain/fence，不能把同宿主
netns PASS 外推为跨机或掉电资格。

2026-11-28 当前 target-state rehearsal 已绑定 `9a78c5c` 并清理 disk4 根；下一步
继续离线 HashiCorp 多成员 durable WAL/native executor 与真实 operator
drain/fence 边界，不能把 rehearsal 的 copy-only state 当转换或跨机/掉电资格。

2026-11-28 target manifest rollback integrity check 已完成定向验证；下一步继续
离线 HashiCorp 多成员 durable state/WAL executor 的真实边界和 rollback
rehearsal。manifest 缺失仍兼容旧 pre-publication rollback；不要以此冒充
WAL conversion、跨机或掉电资格。

2026-11-28 target manifest materialization 已完成实现与定向验证；下一步继续
离线 HashiCorp 多成员 durable state/WAL executor 的真实边界和 rollback
rehearsal。现有 transfer 只复制已 materialized state，2+ 成员无 durable
state 仍必须 fail closed；不要以同宿主 netns、manifest 或 loopback 代替
跨机/掉电资格。

2026-11-28 migration-fence ancestor-symlink 修复已提交；下一步回到 HashiCorp PeerNodeID 版本化契约和离线 WAL/native executor。

2026-11-28 下一步先为 HashiCorp PeerNodeID 建立版本化 per-member mapping/manifest 兼容契约与只读 preflight，再实现离线 WAL/native executor；当前 shared identity 与唯一 manifest 不可直接拼接，不能宣称生产切换完成。

2026-11-28 duplicate-ACK advance gate 已提交；下一步先为 HashiCorp PeerNodeID 建立版本化 per-member mapping/manifest 兼容契约与只读 preflight，再实现离线 WAL/native executor，保留 quorum/Sync/Apply/RF3。

2026-11-28 rollout state v2 对 v1 的读取/下次写迁移与兼容回归已提交；之后继续 HashiCorp PeerNodeID 契约、离线 WAL/native executor 和 Authority/Raft durable 串行热点，不扩大同宿主证据为跨机/掉电资格。

2026-11-28 `commitDirect` single-object fast path 已独立提交；继续 profile Authority/Raft durable 串行和 HashiCorp operator rollout，不减少 quorum/Sync/Apply/RF3。

2026-11-28 已提交 `beginDirect` retry timer reuse；下一步仍回到 Authority/Raft 串行 durable commit 与完整 HashiCorp operator rollout，保留两分钟 deadline、caller cancel、lease/Authority quorum/Data RF3/Sync 边界，不把局部 allocation 优化写成端到端提速。

2026-11-28 下一步仍是完整 HashiCorp operator rollout：停服/排空/fence、native/WAL 转换或明确阻塞的跨机演练；现有 local path guards、target rehearsal 和 netns 不能冒充这些资格。性能方面继续受限 profile，保留 quorum/Sync/Apply/RF3。

2026-11-28 证书 pin 唯一性修复后先完成 utils/hashicorpraft normal/race、root full/vet/pure build 和 commit；之后继续 Authority/Raft 串行 durable commit 的受限 profile 与 HashiCorp offline migration/rollout，不能将本机 mTLS/netns 证据扩大为跨机/掉电资格。

2026-11-28 current `c347b72` weighted/HashiCorp netns normal/race 已通过；下一步继续 HashiCorp 默认 engine identity/open/snapshot/FSM/member production wiring、native/WAL migration executor 与 operator drain/fence/rollback，不把同宿主门禁当跨机/掉电资格。

2026-11-28 `fc29951` smoke 回归通过但只是一对同宿主方向性样本；下一步回到 Authority/Raft durable commit 串行与受限 group commit 真实 profile，保留 pre-drain/Sync/quorum/Apply/RF3 边界。

2026-11-28 durable Create 的 external pre-drain 修复提交后，继续做 core/replica race 和完整门禁；当前性能主因仍是 bbolt/fsync、RPC JSON 与串行 durable command，不能因局部 generation 复用宣称 group commit 已完成。

2026-11-28 HashiCorp status snapshot reuse 已通过 authority normal/race，提交后继续完整 root gate；默认 weighted 的主要成本仍是 bbolt/fsync、RPC JSON 和串行 durable command，不能把 Hashi 局部读优化写成整体提速。继续受限 group commit 评估并保留 quorum/Apply/native Sync/RF3。

2026-11-27 `243277f` 的 strict Create durable-generation 已完成并有真实 disk4 smoke A/B；下一步继续 profile Authority/Raft durable 串行与受限 group commit，必须保留 quorum/Apply/native Sync/Data RF3 确认边界。A/B 只有一对成功样本，不作为正式性能资格。

2026-11-27 `5264885` weighted/HashiCorp product netns normal/race 已重绑并待提交为 docs-only evidence；之后回到当前 HEAD 细粒度性能 profile 与受限 group commit 评估，保留 Sync/quorum/RF3 确认边界。

2026-11-27 snapshot path guard 的 hashicorpraft normal/race、root full/vet/pure build 已通过并待提交；随后回到真实性能 profile/受限 group commit 评估，不删 Sync/quorum、不把局部证据写成提速资格。

2026-11-27 Close/Start gate ordering 的 authority race、root full/vet/pure build 已通过并待提交；之后独立处理 `utils/hashicorpraft.Node.Start` snapshots final/ancestor symlink guard。性能主瓶颈仍是每小写双 Authority durable transaction，不能删 Sync/quorum。

2026-11-27 HashiCorp fresh-state path guard 的 authority normal/race、root full/vet/pure build 已通过并待提交；下一独立步优先修 Authority Close 与 Start 的 gate 顺序竞态，再处理 adapter snapshots path guard。不能把本机 symlink 负控扩大为跨机/掉电资格。

2026-11-27 native migration path guard 的 cluster normal/race、root full/vet/pure build 已通过并待提交；提交后继续 HashiCorp engine open/snapshot/FSM/member production wiring、离线 WAL/native migration executor 与 operator fence/rollback。不能把同宿主 netns 或本机路径 guard 扩大为跨机/掉电资格。

2026-11-27 HashiCorp Meta/Auth current netns normal/race 已绑定 `8d619a6`；继续处理默认 engine switch、native/WAL migration、operator drain/fence/rollback、跨物理机网络、掉电和在线 RAID/EC。netns 证据不能替代跨机资格。

2026-11-27 weighted Meta current netns normal/race 已绑定 `8d619a6`，只关闭同宿主 veth/多数派证据；继续 HashiCorp 默认切换、native/WAL migration、operator fence/rollback、跨物理机网络、掉电和在线 RAID/EC。不要将 netns gate 写成跨机资格。

2026-11-27 Authority migration path guard 已提交，authority normal/race、root full/vet/build 通过。继续生产 HashiCorp WAL/native migration 与 operator fence/rollback；不扩大为跨机或掉电证据。

2026-11-27 weighted batch durable verify 已提交为单个 expected-range read transaction，并通过 normal/race/root full/vet/build；仍不宣称端到端提速，HashiCorp 默认切换、WAL/native migration、operator rollout、跨机网络/掉电和在线 RAID/EC OPEN。

2026-11-27 Raft tail fast path 的合法 JSON corruption 缺口已修复并通过 affected normal/race；提交前继续跑 root full/vet/build。ReadBarrier 局部复用仅是本地热路径优化，HashiCorp 默认切换、WAL/native migration、operator rollout、跨机网络/掉电和在线 RAID/EC 仍 OPEN。

2026-11-27 ReadBarrier committed-term lookup reuse 已实现并通过受影响包 normal/race；仅绑定本地热路径重复读取，下一步仍须完整 root 门禁及真实产品诊断，不能把它写成端到端性能资格。HashiCorp 默认切换、WAL/native migration、operator rollout、跨机网络/掉电与在线 RAID/EC 仍 OPEN。

2026-11-27 配置门禁后的 Auth/Meta netns/veth 已重绑通过。下一步不把该证据扩大为跨机/掉电；继续处理 HashiCorp native/WAL migration、operator drain/fence 与 rollback，或在源码/实测确认后推进持久写路径优化。

2026-11-27 下一步仍是 HashiCorp 生产切换边界：先补三节点 Authority 成员 open/snapshot/FSM 真实接线与离线 WAL/native migration executor 的 fail-closed 演练；当前 static voter gate 和同宿主 netns 不能替代跨机/掉电。默认 Meta/Auth 仍 weighted，不在缺少 rollback/operator fence 证据时切换默认。

2026-11-27 下一步优先审查并实现 HashiCorp engine open/snapshot/FSM/member 生产接线与离线 migration executor；当前 netns 证据只绑定运行时 quorum，不关闭生产切换缺口。

2026-11-27 新 RPC payload fast path 已完成全量门禁；旧 profile 仅给约2.1% Meta sampled CPU 的预检预算，不可写成端到端收益。下一步再决定是否绑定小 A/B。

2026-11-27 direct.prepare 候选未采纳后的下一选点仅为证据补齐：真实 SDK→generation Gate→native snapshot→cleanup queue→Authority 的组合 fixture，先证明排队窗口与取消/Close/Fence所有权，再决定是否实现；同RPC begin+prepare 可行性审查要求服务端snapshot核full-cover、阶段间精确cleanup、晚EAGAIN/unknown不重放，不能借proof或TTL。见[审查](../../docs/direct-prepare-read-proof-next-step-audit-20261127.md)。

2026-11-27 Acquire cohort未达提速门槛，不合入或重包装复跑。下一步只读定位真实RPC重复quorum：weighted Acquire本已无read quorum，不能省不存在的barrier；direct.prepare Gate→RF3 signer同调用exact-cut scope须真实ReadBarrier覆盖proof、cut变化/新volume/Hashi/History原路径，不跳global Gate/proposal/native Sync/RF3。尚未实现。 见[筛选](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 下一步把显式Raft batch接入受限Authority cohort：先审单pure-RAM域私有虚拟prepare/有序epoch/hash与完整gate、取消/unknown所有权，原逐entry Authority Apply/native Sync继续保留；不得据底层API已存在宣布通用groupcommit完成，再按预声明真实A/B决定生产优化。 见[实现](../../docs/weighted-durable-batch-20261127.md)。

2026-11-27 C提速筛选未过，下一独立实现weighted bounded multi-command durable batch：真实HTTP/TxID证明多条原Entry一次同步事务，保留exact ACK/quorum/self durability/index取消/Apply/崩溃；Authority后续虚拟prepare/StageBatch须拒绝跨域Fence→mapping旧RAM准入，不自动重放unknown。 见[筛选](../../docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 下一步实现并检验旧v2 revoke可表达的有界cleanup cohort：现有worker在进入Authority gate前drain，等待gate期间新增任务无法并入；选择移到prepare需保存每任务deadline/permit/Close与未知结果不重排。先真实gate失败回归、再完整root/weighted+Hashi产品和预声明AB，未通过即撤回。Acquire批量需要新event版本，当前不冒充已支持；Sync/quorum/RF3保持。见[实测与限制](../../docs/multiwriter-sync-wait-diagnostic-20261127.md)。

2026-11-27 K 同 cut 空 Append 候选三对无收益已撤回，不继续以局部 Call/Tx 数推断吞吐。下一步仅对本次自建 Meta 进程采集真实 fsync/fdatasync 次数/耗时与等待，测窗须严格落于未改 SDK 实际 measure 区间；保留探针开销限制、PID/ELF/source 绑定和清理。随后由真实 wall 临界路径证据选择可实现修复，Sync/quorum/RF3 不变。完整 rollout/全局退役/在线 RAID/跨机掉电仍 OPEN，见[K 记录](../../docs/raft-samecut-ack-screen-20261127.md)。

2026-11-27 TLS拒绝fixture独立修复提交后，先恢复K NOT_ADOPTED文档（区分最初H1379恢复与本次新测试输入），完成新全量门禁并提交；随后用新clean源码比较点、实际QA ELF/stamp运行owned三Meta+Data1共同20s持久调用诊断，不把trace开销当无探针吞吐。见[修复](../../docs/hashicorp-tls-rejection-fixtures-20261127.md)。

2026-11-27 H修复复制owner退出时丢即时kick，三对c8观察−3.313%、正常吞吐收益未证。下一步用真实Call计数验证同cut已成功ACK后的重复接班，尝试省空Append但必须保留新proposal/pending-cancel进展与fault不自旋；preH active-only CPU两20s窗口/8000成功全读已严格包含，但CPU不覆盖I/O等待。JSON预检去重预算偏小，暂不当主要提速候选；继续定位持久写临界路径与真正groupcommit，同时保持原Sync/quorum。见[本步](../../docs/raft-replication-handoff-20261127.md)。

2026-11-27 不重做U单Tx或修改采纳门槛：已证整轮每副本少2533笔namespace事务但无吞吐收益。下一步验证Raft worker退出时inflight交接丢唤醒的具体交错，并在真实active写窗口内采样CPU/等待；尚无主瓶颈或提速结论。原完整rollout/全局退役/在线RAID及物理资格继续推进，见[U记录](../../docs/namespace-native-atomic-screen-20261127.md)。

2026-11-27 先独立提交V端口所有权fix，再新建U/source-v2基于该clean HEAD，应用U原5prod/6test patch并合并3叶guide前言，原U/source/证据保留不动；新base捕获后重绑定向/root完整/weighted+Hashi实际产品和预声明AB三对原门槛，不放宽Sync/quorum/RF3。 见[端口所有权修复](../../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 先以本步独立admission-cut修复提交为基线，继续实现并实测显式weighted Meta namespace durable-native路径：覆盖bbolt/Pebble/native，保留通用SDK/Hashi/paired默认及原Sync、snapshot exact-cut→tail恢复；constructor仅为明确满足契约的native选择。R placement筛选未过，不重复小矩阵或改门槛凑PASS。下一功能须独立commit、真实失败/恢复回归与完整门禁后再作预声明A/B；全局dirty-owner、rollout、在线RAID、跨机掉电保持原待办。 见[准入修复](../../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 P三对提速screen失败已撤回，不重跑或降门槛凑PASS；namespace convoy与长publish/append仍OPEN。下一步仅审查weighted fresh placement显式native域Authority两事务合一的可达性与恢复边界，尚未实现：保留原quorum/native Sync/Lease/Fencing，snapshot安装、旧prefix、Pending/abort/replay及恢复水位顺序仍原路，不能ahead旁路。源码实现须下一独立步、确定性负控/TxID与完整门禁/预声明A-B后再决定，见[P拒绝记录](../../docs/direct-publish-commit-lock-screen-20261127.md)。

2026-11-27 通知式状态锁筛选未过，不继续放宽门槛或重复小矩阵凑PASS；主树保持原锁。下一步P/source独立完成direct.publish_commit有界owner：短state固定lease/file，锁外原Publish+native commit，dropLease保retiring表项/预算直到owner退出，lateprepare/abort/renew/HTTP/legacy state外等done重验，先放file再state清理、cleanup移交后endMutation，Close原RPCjoin→seal→Wait、Quiesce等pin。先确定性阻塞/取消/关闭/expiry/native Fence负控、定向/race，再重绑本步docs HEAD的root/实际产品和预声明A/B；不能混F的stateMutex或减少Sync/RF3/quorum。见[筛选](../../docs/files-state-wakeup-screen-20261127.md)。

2026-11-27 begin锁边界已闭合，但三对无整体收益。下一步量化/处理剩余direct.publish_commit/append与共识准入串行成本，先按当前clean HEAD确定真实等待/屏障次数，再独立实现安全锁拆分或事务合并；不可放宽exact-cut proof、Sync/quorum/RF3、持久lease/native fencing或重放未知mutation。每步独立commit与预声明A/B，当前[结果](../../docs/direct-begin-lock-boundary-20261127.md)不能叠加成正式旧新提速。真正groupcommit、全局退役、完整rollout、RAID在线写/跨物理机/掉电仍分别open。

2026-11-27 下一步独立拆files direct.begin的namespace状态锁长路径：先短锁准入/pending ownership/MaxPlans permit/mutation pin，再锁外snapshot+持久Acquire/plan/grants，禁止f.mu→s.mu逆序；释放f.mu后按s.mu→f.mu.TryLock重获并复核session/epoch/handle/lease/期限/取消，空窗由provisional ownership阻断同inode冲突。新增真实阻塞/迟到Acquire/sessionclose/quiesce/取消资源回归，旧路由负控；不要一次混入publish_commit/append或放宽exact-cut proof。RPC已通过但三对无整体收益；正式差距/真正groupcommit/全局退役/rollout/RAID在线/跨机掉电仍open。

2026-11-27 listener handoff 独立提交后恢复 RPC 五文件（parked-main-v1），保持新指南内容，并把 root/产品/AB双方都重绑新基线；旧 R/main-v1 race EADDRINUSE 和0build/0timed product/AB准备保留。继续预声明3对×400×c1/c8真实写，全部实际 Sync/RF3/来源与独立审计通过后才报观察；主要吞吐差距/真正 group commit/全局退役/完整 rollout/在线RAID/跨机掉电仍待做。

2026-11-27 proof本步单独commit后，继续真实性能诊断和修复：现有profile wrapper默认readiness抓heap/alloc/goroutine且stock smoke是64KiB，不能冒充256B热写profile；先绑定新clean HEAD/预建server+SDK，用disk4隔离同负载256B c1/c8在实际write stage抓CPU/alloc delta/等待和I/O，定位五application proposals剩余串行成本。不得靠关Sync、降低RF3/quorum或未知mutation replay提速。正式当前HEAD旧新、真正groupcommit/全局dirty owner退役/完整rollout/在线RAID故障写/跨物理机掉电仍分别open。

2026-11-26 本步Hashi生命周期fix独立commit后，恢复0bhljis1 proof 7prodGo+3tests，Authority AGENTS按段合并保留新fix，禁止用旧snapshot覆盖新说明；root完整Go/真实weighted+Hashi普通/实际race重绑，AB另开v2双方clean基线均含本fix及节点/WAL修复。v1 plan/base/candidate仅准备0build0timed、失败产品原件保留；只有全部验证和独立审计完成后再提交proof。见docs/hashicorp-dispatch-readiness-20261126.md。

2026-11-26 继续当前post-commit proof独立实现：/srv/compactfs-xfs/disk4/cpfs-postcommit-proof-20261126.0bhljis1/source，base1d92528；review_generation_binding统筹core/meta/replica/scoped，子agent负责Authority opaque proof和跨层负控。只在同direct commit RPC已成功真实proposal+nativeApply后复用quorum线性化点，仍真实base.Sync/第三Sync故障；旧scope跨RPC、完整Raft未决tail、新命令/fence/换代/取消/ErrIndeterminate严格拒绝或原fresh路径，Hashi未证明时原路。先确定性normal/race，再freeze与root整合/完整Go/真实产品/预声明AB，不能copy/cherry-pick半成品。百万metadata勘误本步已闭合。

2026-11-26 WAL-only单事务不能解决端到端慢：四case c1仅+0.76%、c8 -1.69%。继续按当前source/profiles量化更大串行开销（五application commands、重复quorum RPC/JSON/状态复制）并做独立修复；不能放松Sync/RF3/quorum、延迟真实lease释放或重放未知写。709百万权重108输入/62检查补审已封存im32cuvx，下一独立勘误；generic/HTTP/background/dirty retirement、真正groupcommit/rollout/在线RAID故障写/物理跨机掉电仍open。

2026-11-26 本步node退避独立commit后，保留主树WAL-only既有14文件，按新HEAD+仅7productionGo重建product-gates-v3与ab-v3两端；所有Go完成、713生产/全测试/ELF/plan/source/SHA预绑定后才执行base1/candidate1/base2/candidate2相同400×c1/c8。ab和ab-v2均0timed保留，v3 coordinator不回显raw尾日志。原E2E403归因与1M权重补审勘误仍独立open。

2026-11-26 普通Apply幂等先独立commit后，再恢复_banc_n4/source的WAL-only staged功能；其713生产输入已绑定production-v2.patch 991fcac8ba804bf61fd0a21d4e409fceedce894877c623401360adcc509511d8与独立weighted/Hashi四产品gate，三Authority tests+stage Lease tests/共享helper均封存。按最终文件合并，不覆盖/删除本步普通旧API测试/笔记；重新root全门禁并把性能AB两端都重绑含本步修复的clean基线，旧414计划保留且尚无计时case。另709218d百万run发现额外权重误报，需下一独立errata，不能把已审三报告族外推全历史。

2026-11-26 权重报告与历史errata已闭合，下一步继续实质写性能优化。初查成功direct mapping后每文件立即提交精确lease cleanup；不可人为拖延到下一Acquire而增加同inode跨client冲突窗口，也不可用RAM drop冒充持久释放。核定namespace/lease命令可安全组合或Sync/Close重复门禁的真实成本，再做独立实现/失败边界/真实A/B；完整groupcommit、dirty owner代际退役、Hashi rollout与物理跨机/掉电仍分别open。

2026-11-26 pending功能闭合后先独立修 scripts/benchmark-multiwriter.py 的voter_weights硬编码，直接从实际generated consensus.members提取weight/priority，不改变实跑配置或历史raw，单次小型真实smoke核对报告与retained配置；再按逐个证据补历史权重errata，不能沿用错误元数据宣称资格。真正multi-command groupcommit、Authority两事务优化、dirty owner代际退役与完整Hashi rollout仍独立待做。

2026-11-26 前台direct mapping与Files/health代际绑定已关闭并完成全门禁；继续实质性能优化，优先验证weighted leader能否在不计未持久self ACK的前提下把本地append+hardCommit合成一笔事务，必须覆盖term/cancel/ReadBarrier/恢复/强杀，不能称多command group commit或减少Sync确认。另需独立设计并实现dirty/staging/history/orphan owner可重试退役，再收口generic/HTTP/background跨代提交；不能给旧RAM CloseLocal/ReapOrphan统一豁免。完整operator rollout/native drain、RAID/EC故障中写、跨物理机和掉电继续open。

2026-11-26 direct.publish_commit 在1fbe7ab上完成完整门禁、普通/实际race产品netns和四case交错诊断，独立167项核对一致，本步单独提交。后续优先修Hashi底层dispatch Ready短窗/Files代际health绑定，再推进生产operator rollout/native drain及写路径真正group commit；原应用命令/Sync/quorum/RF3边界保留，不能提前ACK。正式current HEAD更大矩阵、RAID/EC在线故障中写入、跨物理机与掉电均分别跟踪。

2026-11-26 inventory 3a83753 已提交；HashiCorp native Apply Pending readiness 的负控/全量门禁已完成，本步单独提交后恢复 disk4 suspended-feature 的 direct.publish_commit（03e69e6188f185ef142314682fbf41020b8c584058f61ba228782fb4a927b3f5 tracked patch + 4 个校验副本），重绑同一修复 commit 做实际普通/race 产品 netns，随后才跑预先声明的四 case A/B。底层 dispatch Ready 与已发布 Files 的 Term/Activation 绑定另步评估，不能靠 retry/sleep 或 mutation replay 凑通过。

2026-11-26 inventory 跨秒幂等修复单独 commit 后，先恢复 NnL6NUw0/suspended-main（tracked8950e5e314dccf311e9bc5245759a82551ef37adb87fa3dfac7152e2a3296e96+2untracked）的 native readiness 修复并完成完整门禁/commit；随后恢复 wb3alq0r/suspended-feature 的 optional direct.publish_commit，重绑普通/race 产品 netns 和四 case A/B。不得遗失两份完整SHA备份或将尚未跑的A/B写成PASS。

2026-11-26 同live plan HashiCorp native admission回归已整合、普通/race与skip-admission负控通过，不重做。本步后继续独立完成bounded direct.publish_commit：fixed/raw/非append单leaf、optional capability/旧端兼容、canonical winner先验证、native admission/两条持久事务保留、失败或丢ACK不重放；先真实RPC边界与race，再当前源码绑定A/B。复用已成功disk4 Go cache减少SDK准备等待，明确setup缓存与产品缓存口径。完整operator rollout/native drain、RAID/EC故障中写入和外部物理故障仍待。

2026-11-26 codec重复inspection已优化并真实A/B，整体吞吐收益仍微小；下一独立提交整合已实测的同live plan HashiCorp native admission回归，普通/race正控与仅skip admission负控绑定clean5f82ad6产品。随后继续bounded direct.publish_commit（fixed/raw/非append singleton，可选协商，保留canonical/native admission/两条持久事务、错误不重放），先测试再产品AB。完整rollout/native drain、RAID/EC故障中写入、跨物理机/掉电仍待验。

2026-11-26 正式3轮×1k/10k对比已绑定dcdfbae且严格资格通过；不再重复该运行。下一步保留原live plan验证HashiCorp native CommitAdmission，必须用仅跳过Engine admission的隔离负控证明；同时独立准备Authority command codec重复解析优化，复用已严格验证fields，不能删除任何校验/Sync/quorum/RF3。codec须固定工作量微基准及真实产品A/B后按证据报告；继续direct.publish/commit与持久事务热点，最后完整rollout/native drain和外部故障验收。

2026-11-26 下一步先从本步clean HEAD建立disk4 detached current/legacy checkout，运行声明一致的3轮×1k/10k正式旧/新比较，再用同checkout的strict verifier显式绑定预先捕获的current commit/tree。保留current work和client ELF，不使用allow-nondetached/skip-runtime-probe/force；测试/benchmark顺序运行、无其他本任务负载重叠。协调器max-total-hours不是整组global deadline，正常owned cleanup与超时遗留必须分别复核，不可全局pkill。HashiCorp paused-writer同宿主组合已过，继续native admission和真实Meta/Auth/native stop/fence/start/confirm/rollback；性能下一阶可独立复用legacy command首次strict JSON inspection，保留全部未知/重复/尾随/上限校验后固定次数实测，不能关Sync/RF3提前ACK。

2026-11-26 下一步：decode cache已有真实写入诊断收益但正式old/current仍需当前clean HEAD矩阵。先独立闭合HashiCorp failover前持有已publish direct plan的paused-writer/fence证据：fresh admin list绑定旧完整record与Fence、替代leader在旧Expires前Fence严格前进/旧record消失/新range准入，旧commit拒绝。不能仅凭新leader无旧handle的ESTALE冒充native durable Validate；明确同宿主netns边界。之后继续生产rollout/native drain、固定当前HEAD正式3轮1k/10k对比、direct.publish/commit及GC/RPC热点，保持确认即持久。

2026-11-26 下一步性能：direct.prepare锁边界已拆分但普通写吞吐仍未改善。profile显示weighted raft entryOptionalLocked反复DB.View/Get→JSON Unmarshal→checksum marshal；下一独立改动评估有界decode cache，每次仍读当前WAL并逐字节比对已完整验证的owned raw，仅完全相同才复用，Data返回必须clone，miss/坏字节/删除/DB error保持原失败，不能略过完整性检查。先做overwrite/truncate/snapshot/compaction/重开/别名/预算负控，再真实A/B、全门禁；之后direct.publish/commit与持久批提交仍待处理。

2026-11-26 下一步性能：有界exact cleanup已闭合，但普通写没有合批，整体性能仍慢。独立实现 direct.prepare 短锁准入/对象预算预占、锁外Store/签票、短锁重验发布；不能持f.mu后重拿s.mu形成ABBA。abort/renew/session.close/Quiesce/Close及取消必须负控，prepared未安装对象由进行中的调用独占释放；完成后真实交错A/B和全门禁再提交。随后继续direct.publish/commit与持久事务边界。

2026-11-26 Next performance：Close cleanup等待已可取消/重试，接下来实现exact ReleaseBatch与真实files清理链合并；新批处理应在Acquire前预占有界cleanup预算，首项立即提交、仅合并当前积压，不加固定linger、不引入overflow无界goroutine。队列任务仍逐项join，Close封队后锁外排空；全部exact token在Authority prepare内验证并复用v2 revoke，不能误删renew后lease。

2026-11-26 Next performance：两级batch grant已完成，接下来在真实cleanup链合并exact lease release，复用现有v2 revoke targets；必须Authority prepare内验证完整token、保留renew后新lease，队列及生命周期有界、低c1不固定linger、Close可取消并join。先完成本步独立commit，再实现下一步；随后再评估Raft持久事务/批提交，保持确认即持久边界。

2026-11-26 Next performance：Meta RF3 batch issuer已完成，保留create/post-publication Sync及5个application command。下一个独立commit实现external Auth `token.issue.batch`，一次fresh Auth gate后同一immutable snapshot逐项policy/身份expiry/v3 origin revision检查，bounded ordered结果且失败不重放；先完成兼容/撤销/取消负控，再同负载交错实测。之后评估exact lease release批提交和Raft持久事务；不能以异步ACK/关Sync换吞吐。

2026-11-26 Next performance（优先级已更新）：单条 inventory 快路径已提交但无端到端收益。当前证据表明一次 256 B 写串行 5 个 Authority/Raft command、每个 command 在 Authority 与 weighted Raft 各 2 次 bbolt 事务、每次默认 2 次 fdatasync。下一步先消除两条冗余 barrier：(1) create 事务已持久仍把共享 Handle 标脏，导致首个 ExternalSnapshot 再做一次 metadata Sync；(2) 三份 RF3 grant 各自调用一次 `authority.Check` quorum barrier。两项都必须保留 leadership/fencing 判定，再评估 Raft append group commit。

2026-11-26 下一步把 rollout quarantine resume 接到真实 operator stop/fence 的完整演练：在隔离目录先让 Meta/Auth 真实 quiesce、再产生 native drain evidence，然后崩溃重试；当前修复只覆盖本机 durable 状态与 fixture 进程。随后继续 HashiCorp 生产 Meta/Auth engine 切换、HashiCorp paused writer/FenceAll/ESTALE 与跨物理机网络。

2026-11-26 Next performance: Placement 单屏障已通过 focused normal/race，端到端无收益；下一步以真实 trace/命令计数定位 Authority 与 weighted Raft 的逐操作持久事务，优先做不改变 quorum + durable-before-ACK 的 bounded group commit。当前 `writer-lease`、`placement`、`namespace` 每个逻辑小写仍至少各有一次 Authority command。

2026-11-26 下一步继续真实 Meta/Auth/native operator stop/fence/start/confirm/rollback；native drain producer、HashiCorp paused writer/FenceAll/ESTALE、跨物理机网络、掉电和生产默认 engine 仍未闭合。

2026-11-26 下一步继续真实 Meta/Auth/native operator stop/fence/start/confirm/rollback；HashiCorp paused writer/FenceAll/ESTALE、跨物理机网络、掉电和生产默认 engine 仍未闭合。

2026-11-26 下一步把 本步提交 的 envelope 接到真实 Meta/Auth/native operator stop/fence/start/confirm/rollback；随后处理 evidence source cut 与 canonical bundle 的进一步绑定、HashiCorp paused writer/FenceAll/ESTALE、跨物理机网络、掉电和生产默认 engine。不得用同宿主 helper 或 netns 证据代替这些资格。

2026-11-26 下一步仍需把 `migration-fence` 接到真实 Meta/Auth operator stop/fence/start/confirm/rollback；当前 coordinator helper 只验证 argv 环境绑定，不能替代 native drain、跨节点 fencing、跨物理机或掉电证据。

2026-11-26 下一步用真实 rollout coordinator argv 直接调用 migration-fence，验证同一 migration ID 的 Meta/Auth evidence 绑定，再接 native drain/confirm/rollback；保持跨物理机和掉电边界未闭合。

2026-11-26 下一步把当前 Auth/Meta netns 多数派证据与真实 operator stop/fence/start/confirm/rollback 连接，使用 `migration-fence --evidence-file` 绑定 Meta/Auth response，再由 native executor 产生第三份 evidence；不得把 netns 或 race harness 升级为跨机/掉电资格。

2026-11-26 下一步用真实 Meta/Auth/native operator stop/fence/start/confirm/rollback 产出三份 evidence，再把同一 migration ID 绑定到 rollout；`--evidence-file` 只覆盖 Meta/Auth response，不能填充 native drain 或跨机/掉电资格。

2026-11-26 下一步把已接通的 Auth migration-fence CLI 绑定到真实 Meta/Auth/native operator stop/fence/start/rollback 演练；保持同宿主 RPC 路由证据与跨节点 drain、跨物理机网络、掉电和生产默认引擎切换的明确区分。

2026-11-26 Authority entry-hash validated-store variant has focused normal/race tests, full test/vet/build, and a disk4 local bbolt benchmark; retain the benchmark as local diagnostic only. Keep all untrusted wrappers hash-checked and do not infer Raft/RF3/cross-host throughput.

2026-11-26 `4fbd34c` Data transfer scratch-buffer pool passed data normal/race, full test/vet/build and a controlled disk4 local A/B; preserve the result as a same-host allocation microbenchmark only. Continue real Meta/Auth/native operator evidence and HashiCorp production cutover work; do not infer RF3 or cross-host throughput from this change.

2026-11-26 Next: bind the passing same-host target-state rehearsal to real Meta/Auth/native operator stop/fence/start evidence where the environment permits; do not upgrade the disk4 loopback/race timings to cross-host, power-loss or production cutover claims.

2026-11-26 Next: run the quarantine retry inventory-binding change through full test/vet/build, then continue connecting target-state lifecycle to real Meta/Auth/native operator evidence. Keep per-member non-atomicity, cross-host, power-loss and production cutover open.

2026-11-26 Next: run the native source stable-FD change through full test/vet/build, then close the remaining quarantine retry digest gap and bind the lifecycle rehearsal to real Meta/Auth/native operator evidence. Keep cross-host, power-loss and production cutover open.

2026-11-26 Next: run the migration-fence stable-FD change through full test/vet/build, then continue binding target-state lifecycle to real Meta/Auth/native operator stop/fence/start evidence. Keep cross-host, power-loss and production cutover open.

2026-11-26 Next: run the server target-state map stable-FD change through full test/vet/build, then continue binding the proven target-state lifecycle to real Meta/Auth/native operator stop/fence/start evidence. Keep cross-host, power-loss and production cutover open.

2026-11-26 Next: connect post-start rollback inventory proof to real operator Meta/Auth/native stop/fence/start commands and then seek cross-host/power evidence; current tests use same-host synthetic state and cannot close production cutover.
2026-11-26 Next: connect the proven same-host target-state lifecycle rehearsal to authenticated Meta/Auth/native stop/fence/start evidence and then repeat only where the operator can supply real cross-host or power-loss evidence; keep those qualifications open. Do not treat the disk4 loopback run as production cutover.
2026-11-26 Next: run real three-member target-state materialization/start/leader-kill/rollback rehearsal in isolated disk4 paths; stable-FD hardening does not replace lifecycle or cross-host/power evidence.
2026-11-26 Next: audit HashiCorp state materializer source-file copy paths for stable-FD streaming, then continue real target-member lifecycle rehearsal.
2026-11-26 Next: audit `utils/hashicorpraft` bootstrap marker reads and HashiCorp state materializer copy paths for equivalent stable-FD binding, one independent commit at a time.
2026-11-26 Next: apply the same stable-FD binding to `readNativeMigrationManifest` and any remaining operator input readers, then continue real target-member lifecycle rehearsal; no cross-host/power qualification yet.
2026-11-26 Next: harden `readMigrationRolloutState` and native migration manifest readers with the same stable-FD binding, one independent commit at a time; keep cross-host/power and operator lifecycle evidence explicitly open.
old-singlewriter formal verifier 的动态 2×2 fixture 已加入全局状态恢复回归；继续保持历史 3×3 证据 `INCOMPLETE`，不要把测试修复外推成性能资格。

RPC frame MAC 低分配优化已完成并有字节等价回归；后续仍需真实端到端 profiling/网络与 Raft 证据，不能把 microbenchmark 外推为正式性能资格。

rollout 外部命令 process-group cancellation 已补齐并通过 Linux 普通/race 子孙进程回归；下一步仍是把真实 Meta/Auth/native operator stop/fence/start/rollback evidence 接入，不能将本机命令清理升级为生产切换资格。

rollout evidence 已改为 Linux stable-fd/O_NOFOLLOW 读取并有 symlink 负控；下一步仍需真实 operator evidence 内容和三成员 stop/fence/start/rollback，不能把路径安全性当成 drain/fence 证明。

2026-11-26 placement Publish readback 热路径已完成代码、受控 A/B、placement 普通/race、全仓 test/vet/build；clean binary smoke 仍只按同机 loopback 正确性观察。不要把约 1.7% wall/4.1% allocations 的本地 RF3 HTTP 样本外推为端到端吞吐；继续处理真实 Meta/Auth/native operator evidence、HashiCorp 生产切换和跨物理机/掉电阻塞。

Auth HashiCorp 同宿主 netns/veth gate 已补齐并普通/race 复跑；下一步把这份 Auth 网络证据与真实 Meta/Auth/native operator stop/fence/start/rollback evidence 绑定，继续保持跨物理机、掉电和生产切换未闭合的 fail-closed 标注。

`9071aae` smoke 证据已记录；下一步继续真实 Meta/Auth/native operator evidence 与 HashiCorp 生产切换边界，保持跨物理机网络、掉电和正式 old/current 对比未闭合的标注。

2026-11-26 product HashiCorp netns/veth gate 已在 `6b5fe12` Data 变更后复跑通过；下一步仍需真实 Meta/Auth/native
operator evidence 与三成员 stop/fence/start/rollback restart，不把同宿主 veth 证据升级为跨物理机或生产切换资格。

2026-11-26 Data inventory group commit 的 33-stage disk4 smoke 已成功并清理干净；下一步仍需以真实 RF3/receipt
读回和受控 before/after 评估数据写路径，不能把本轮单宿主 smoke 解释为端到端收益。继续推进真实 Meta/Auth/native
operator evidence、HashiCorp 生产切换和跨物理机网络资格。

2026-11-26 Data inventory group commit 已完成代码和受控 catalog microbenchmark；提交前需完成 data 普通/race、
全仓 test/vet/build，并在当前 Data smoke 中只观察正确性/无回归。不得把本地 bbolt 批提交外推为 RF3、跨机或
端到端吞吐；继续保留 payload fsync、inventory-before-payload、receipt、quorum 和 fencing 边界。

2026-11-26 rollout CLI 文档已与 `4c49a50` schema 对齐；下一步需要用真实 Meta/Auth/native operator 命令而非测试 helper
写出三份 evidence，演练 stop/fence/start/rollback restart。

2026-11-26 rollout evidence-file binding 已提交为 `4c49a50`；cmd/cluster、cmd/server 普通/race、全仓 test/vet/build 均通过。下一步
把真实 Meta/Auth/native operator 产生的证据文件接入三成员 stop/fence/start 演练；文件 SHA 绑定仍不等于内容语义、
跨节点 drain、native/WAL 转换、跨物理机或掉电资格。

2026-11-26 当前 HEAD 的 Authority/product netns/veth gate 及 race harness 已复跑通过并清理干净；下一步继续把 target-state inventory 接到
真实 stop/fence/start/native executor，做同一 migration ID 的三成员 transfer、旧 writer 拒绝和 rollback restart。当前
netns 结果仍不能替代跨物理机、掉电或生产 HashiCorp 切换资格。

2026-11-26 credential verify allocation fast path 已提交为 `5d3fc4c`；受影响普通/race、全仓 test/vet/build 均通过。继续保留
完整 token MAC/过期/epoch/scope/fencing 校验；该微优化不能降低 Data 文件 fsync、RF3、quorum 或跨机确认成本。

2026-11-26 `83d1415` Local sync smoke 已完成且自有进程清理干净；下一步不要把单轮 wall time 当性能收益。需继续
以真实 RF3/receipt 读回和受控 before/after 评估目录 barrier，并优先处理仍占主导的文件 fsync、Meta quorum/bbolt
和 HashiCorp rollout/native target-state executor。跨物理机、掉电与正式 old/current 资格仍未闭合。

2026-11-26 Local directory `SyncDir` generation barrier 已完成实现和 backend 普通/race；下一步跑全仓 test/vet/build，
并检查与 Data/RF3 真实 smoke 的正确性和无回归。该步不能把同进程目录合并外推到跨进程、跨物理机、掉电或正式吞吐。

2026-11-26 requestMAC text buffer 已完成实现和等价性测试；下一步跑 cluster 普通/race 与全仓 test/vet/build，确认
无协议回归后提交。该步只降低认证分配，不能改变 HMAC、token expiry、fencing、quorum、native Sync 或 RF3 边界。

2026-11-26 disk4 smoke 已完成且清理干净；下一步不要把单轮 33-stage loopback wall time 当成性能收益。继续审查
逐操作 Raft/quorum、bbolt/native Sync、RF3 成本；任何优化都必须保留确认即持久、fencing、native watermark
和 RF3 语义，并用同参数 before/after 或受控微基准证明。HashiCorp rollout 的真实三成员 target-state/native
executor、跨物理机网络和掉电资格仍未闭合。

2026-11-26 ApplyReplication marker 判断已并入单次 bbolt Update，受影响普通/race 通过；这只减一次本机 View/事务切换，仍需 disk4 受控 A/B 观察，不能把它写成端到端吞吐资格。后续继续保留旧序号坏 payload+Sync、失败重试和 quorum/native/RF3 边界。

2026-11-26 weighted proposal completion proof 已完成普通/race；它只减少 weighted proposal 后一次本地 Raft Status 锁/快照，不能改变逐操作 quorum/native Sync 主成本。下一步优先把 `meta.ApplyReplication` 的 marker 读取并入同一 bbolt Update，保留旧序号坏 payload 只同步、Sync failure/retry 和 context 边界。

2026-11-25 placement `preferRegion` 已改为固定 RF3 稳定分区，合成读路由约快 3x、分配由 5 降至 1；不能外推 RF3 网络吞吐。下一步继续在真实受控数据路径复核 region/fallback 行为，并审查 Authority/Raft/bbolt/native Sync 逐操作成本。

2026-11-25 placement Record 校验的 RF3 重复检查已去掉临时 seen map，合成校验约快 9% 但总分配未降；不能外推 placement/RF3 吞吐。下一步继续审查 region 路由与 Authority/Raft/bbolt/Sync 逐操作成本，保留 RF3 和持久确认边界。

2026-11-25 Data Client 单入口 GET 直通已完成并通过 data 普通/race；本地 HTTP microbenchmark 只显示约 1–2% wall 和 8–10 alloc/op 改善，不升级为正式性能资格。下一步继续审查 placement/RF3 读路径和逐操作 Authority/Raft/bbolt/Sync 成本，任何批处理都必须保留确认即持久、quorum、native Sync 与 RF3。

2026-11-25 source inventory digest 绑定修复已提交，普通/race、全仓 test/vet/build 均通过。下一步继续在 disk4
隔离目录做三成员 transfer/rollback restart 演练；source digest 只证明已 materialized inventory 未被替换，仍不等于
WAL/native 转换、跨物理机或掉电资格。

2026-11-25 current `87de481` 的 Authority-only/product netns/veth 复跑通过 1.45s/10.03s；下一步仍需真实三成员
target-state 与 Meta/Auth/native stop/fence/start 端到端演练，以及跨物理机端口隔离。当前结果只属同机 Linux 网络，
不能写成跨机、掉电或生产资格。

2026-11-25 durable rollout target-state 接线已提交，普通/race、全仓 test/vet/build 均通过。下一步在 disk4
隔离目录演练真实三成员 stop/fence/start/rollback restart。source inventory/map 只代表已 materialized 状态，仍需
native/service evidence、真实跨物理机网络与掉电演练，不能把本机 fixture 当生产资格。

2026-11-25 `migration-target-state transfer|rollback` CLI 已提交，受影响普通/race、全仓 test/vet/build
均通过。下一步在隔离目录继续真实三成员 operator executor 的 stop/fence/start/target-before-write/rollback
restart 演练；CLI 只调用已 materialized state wrapper，仍不能把逐目录发布当跨目录事务或生产资格。

2026-11-25 target-state transfer wrapper 已提交，authority 普通/race、全仓 test/vet/build 均通过；
再逐步把它接入实际三节点 operator executor，演练 partial publish 与 rollback restart；不能把逐成员 rename
当跨目录事务，也不能把已 materialized inventory 当 WAL/native 迁移或跨物理机资格。

2026-11-25 HashiCorp rollout target preflight 已提交；普通/race、全仓 test/vet/build 均通过。下一步把
canonical target manifest/inventory 接到真实三节点 operator executor，
做实际 stop/fence/start/confirm/rollback 重启演练；当前只读 inventory 不等于 WAL materialization，也不能冒充跨
物理机、掉电或生产切换资格。

2026-11-25 当前 HEAD 的完整产品 netns/veth gate 已复跑通过 10.17s；下一步仍是 native domain/Authority
统一迁移 executor 和真实跨物理机端口隔离，不能把同机网络门禁升级为跨机或掉电资格。

2026-11-25 RPC frame-size smoke 复测无明显回退但未形成收益资格；下一步仍需把时间花在逐操作
Raft/bbolt/RF3/Sync 成本与 HashiCorp migration executor，不能以单轮 profile 替代正式 old/current。

2026-11-25 RPC `fitsFrame` 重复 marshal 已去除并完成 cluster 普通/race 回归；
下一步需在 disk4 隔离真实 Meta/Data 参数下复跑同条件 A/B，确认 wall/CPU/错误率
变化后再决定是否保留结论。最终发送 marshal、HMAC、quorum、Sync、RF3 不得删除。

2026-11-25 follow-up

当前 HEAD `07f882a` 的 Authority-only netns/veth gate 已完成普通与 race 复跑
（1.441s/2.502s），并确认 disk4 临时根、namespace、bridge 清理干净。下一步
继续 native domain/Authority 的统一 operator-owned migration executor 与真实
跨物理机端口隔离；不能把同机结果升级为跨机、掉电或生产资格。

2026-11-25 disk4 smoke pprof 已定位当前慢点：Data `Syscall6` 44.78%、`Local.PutImmutable`/fsync 累计 19.40%；Meta JSON 解码约13%、weighted Raft/bbolt Update/View 约10%。这些是单宿主诊断样本，不是性能 PASS。下一步只能在隔离数据集上做一项语义保持的批处理或编码分配优化，并以前后同参数 A/B、确认即持久/fencing/native watermark/RF3 回归绑定；不许关闭 Sync 或减少副本。

2026-11-25 Auth quiesce 的 Apply drain 与 callback 内 sequence 稳定性已闭合；下一步仍需把 Auth/Meta 本地 evidence 绑定同一 migration ID，接入 operator-owned stop/fence/target-before-write executor，并在真实三节点环境演练。不能把本地 apply barrier 当作跨节点或掉电证明。

2026-11-25 rollout rollback intent 已支持 `Step` 重启恢复；下一步仍需把该 durable 编排接入实际 Meta/Auth stop/fence/start 命令，在隔离环境演练 proof/quarantine 中途重启，并取得真实三节点切换证据。跨目录原子性、跨物理机网络和掉电仍未闭合。

2026-11-25 HashiCorp fresh bootstrap 的多成员 guard 已提交；下一步必须实现 versioned target-member manifest 与各节点 durable state materialization，或保持 fail closed 后在真实三节点环境演练，不能复制单节点 DB 冒充三节点历史。

2026-11-25 migration-fence CLI 已提供严格 authenticated `fence|clear|status` 控制面；Meta 与 Auth 都能返回各自本地 quiesce evidence。下一步仍是把两侧 native/service drain evidence 绑定统一 migration ID，接入 operator-owned stop/fence/target-before-write executor，并在真实三节点环境演练。CLI 本身不提供生产切换、跨物理机或掉电证明。

2026-11-25 HashiCorp proposal post-apply 快路径 `ddc1f5f` 已完成；weighted disk4 smoke A/B 仅证明无回归，不能外推 HashiCorp 性能。下一步继续 Meta/Auth 统一 stop/fence/target-before-write 与真实三节点迁移演练。不得删除 quorum、native Sync 或 RF3 确认边界。

2026-11-25 Meta 与 Auth 现在都有 authenticated Authority fence 入口和本地 quiesce evidence；下一步把两侧同一 migration ID 的 native/服务排空 proof 编入统一 operator executor，再做真实三节点演练。

2026-11-25 下一步为 Auth 设计不自锁的 native drain/quiesce admin path，并把 Meta/Auth 两套 evidence 绑定同一 migration ID；随后做真实三节点 target-before-write 与旧 writer fence 演练。

2026-11-25 fence native watermark recheck 已完成；下一步接 Meta admin RPC 的 Files.Quiesce evidence 与 Authority pre-fence proof，Auth 侧仍需独立 drain/接线设计。

2026-11-25 fence quorum barrier 修复已完成；下一步继续 Meta authenticated quiesce 接线，返回 Files local proof 与 Authority pre-fence cut，不能把本地 barrier 当跨节点证据。

2026-11-25 下一步把 `Files.QuiesceProof` 作为 Meta authenticated migration fence RPC 的本地 evidence，与 Authority pre-fence stable status、DomainApplied 和 native migration IDs 一起返回；保留明确的同机/本地边界，再做真实三节点演练。

2026-11-25 durable migration fence 已持久化 target-side Authority admission gate，并通过 HashiCorp restart/canonical tamper/weighted reactivation 回归；下一步把它接到 authenticated Meta/Auth quiesce：在 Files.Quiesce 排空 mutation 时绑定同一 stable cut、native watermarks 和 migration IDs，生成 target-before-write proof，再演练真实三节点切换。当前 fence 仍不等于 native proof、跨节点 rollout 或跨物理机/掉电资格。

2026-11-25 发现并修复 migration manifest 非空 cut 的 head hash 宽度错误；下一步闭合 HashiCorp 迁移目标首次静态组 bootstrap：仅合法 migration stamp/manifest 可生成空 hashicorp 状态，半成品和任意历史继续拒绝。

2026-11-25 apply snapshot reuse 的普通/race、全仓门禁和 fresh disk4 A/B 已完成；结果为无回归、无可辨识
端到端收益。下一步回到 HashiCorp rollout：目标 proof 必须绑定 durable quiesce/read-only token 和
native/Authority stable cut，不能信任未认证 `/replicaz` 健康状态。

2026-11-25 apply snapshot reuse 已实现并通过 authority 普通/race；下一步用 clean parent 与该提交
跑 disk4 smoke A/B，核对完整 map/duplicate/replay 结果；该步骤现已完成，原始报告只显示无回归。

2026-11-25 `journalStatus()` fresh disk4 A/B 已完成：apply 动态 status-lock 优化无回归但未形成可辨识端到端
收益。下一步先用受控 profile/计数拆分 Authority/Raft/RF3 confirmation 成本，再评估不改变确认边界
的批处理；不要把单轮 smoke 当正式吞吐资格。

2026-11-25 `journalStatus()` apply 快路径的 authority 普通/race 与 clean disk4 A/B 均已完成；原始报告
只显示无回归、未形成可辨识端到端收益。后续仍需受控 profile/计数拆分确认成本，再评估批处理候选。

2026-11-25 weighted status hot-path 的 fresh disk4 before/after smoke 已完成；两侧均成功但端到端写类
阶段无可辨识收益。下一步先把 FSM 内部 apply 的动态 `Status()` 替换成仅读持久水位的快照，保留 admission
和诊断的动态 Raft 状态，再用受控 profile/A-B 验证，不能只凭单轮结果宣称性能提升。

2026-11-25 rollout coordinator 已闭合 durable operator 编排边界；下一步应把该 API 接入实际 Meta/Auth
停机切换命令，先在隔离环境演练同一 migration ID 的 stop/fence/start/confirm/rollback 重启路径，再取得
真实三节点 Authority 切换证据。当前实现仍不提供跨目录原子性，跨物理机网络、物理掉电和正式 HashiCorp
生产切换继续保持未完成；不得以同机 helper 或 netns 结论替代。

2026-11-25 compare 工具已复用父 GOMODCACHE，benchmark 冷启动不再因隔离 HOME 反复下载 module；下一步仍需从 clean detached
checkout 重跑短矩阵才能取得 formal verifier qualification，产品写路径的逐操作确认热点另行评估 group commit 边界。

2026-11-25 old/current 短矩阵已绑定 `9694af8` 并成功跑完 2×(1k,10k)，但 formal verifier 因 current source 非 detached 拒绝；
若要升级第 2/19 项，必须从 clean detached checkout 重跑同一声明矩阵。性能定位显示每操作 Authority/RF3/backend 确认是稳定热点，
后续 group commit/批量化必须保留确认即持久边界，不能关闭 Sync 或降低副本。

2026-11-25 `ValidateMigrationBundle` 已把 Authority/native 两套离线目标绑定到同一 canonical stable cut，并对 source/target
清单和文件摘要做只读复核；下一步仍是 operator-owned stop/fence/target-before-write 编排和真实受控端口/跨物理机演练，
不能把 preflight 当成统一切换或原子提交。

- 2026-11-25 Authority 已公开 `PlanAuthorityMigrationTo(directory, EngineID, now)`，固定当前版本并复用 stable-cut/canonical manifest 门禁；下一步仍需把 Authority 与 native bundle 编成统一停机/fence/target-before-write executor。

- 2026-11-25 native bundle 的 strict Authority binding 已补齐：通过 canonical Authority manifest loader 校验 source cut、digest 和 destination engine，避免伪造 `AuthorityDigest`；下一步仍是统一停机/fence/target-before-write 编排和生产切换。

- 2026-11-25 产品层 netns/veth gate 已实测 PASS：真实三 Meta/三 Data 进程、bridge 地址 Data 回连、mTLS HashiCorp 选主、单/双 follower veth 隔离、无多数派拒写、旧 leader 替代和同 state 追赶均通过。证据仍限单机 Linux 内核网络，下一步继续统一 native domain migration/fence 编排与真实跨物理机条件。

- 2026-11-25 HashiCorp native 无 snapshot 同状态重启已修复并有 Authority/独立产品进程回归；下一步仍是 operator-owned
native domain migration、离线 executor/回滚演练和真实端口/跨物理机隔离，不能把同机 relay gate 写成生产切换或掉电完成。

- 2026-11-25 HashiCorp Meta 独立进程 relay gate 已含同一 state/relay 的旧节点持久重启、native domain 重建和 tail 追赶；
不能把 HTTP 控制面直连的 Raft relay 结果升级为整机、跨物理机或掉电证据。正常 HashiCorp 重启的对齐
watermark 已走单次 head 校验快路径；下一步仍是 native migration executor 和真实网络隔离。

- 2026-11-25 migration stability gate 已拒绝 pending/不稳定 cut；native domain bundle 与 Authority
executor 仍是两个 operator-owned 阶段，尚无统一停机/fence/target-before-write 编排，生产切换不能宣称完成。

- `1b62bb9` 已让 native bundle 与 Authority executor 使用同一稳定 cut 门禁；下一步仍需 operator
提供停机、旧 writer fence 和 target-before-write 证明，不能自动拼接两套目录复制。

- 2026-11-25 `6cdf1a1` native bundle 已独立提交并通过 cmd/cluster race、整仓 test/vet/build；下一步转向真实受控端口/网络隔离矩阵，仍需 operator 提供停机、旧 writer fence、target 未写入证明；bundle 不自动切换 Meta/Auth。
- 2026-11-24 下一步先完成迁移清单 head-hash 形状门禁提交；随后再做 operator-owned native domain bundle/verify/rollback。Authority executor 继续只负责 authority.db，不反向导入 namespace/placement/writerlease。
- 2026-11-24 Meta 命令层 HashiCorp gate 已补齐并通过普通/race：真实 `MetaServer.Run`、Gateway/Auth/Data 组装和 mTLS 选主/少数派拒绝/旧节点恢复已闭合。下一步仍是 operator-owned native domain copy 与停机 rollout、真实端口/跨物理机隔离；不能把同机 loopback gate 当生产切换或掉电资格。
2026-12-02 Next: commit the whole-file entry-gate fold after the normal/race and full repository gates, then run a predeclared exact-ELF three-pair c=1 A/B against baseline `82746aa2` and the new candidate. Use the same candidate SDK runner on both sides, 1000x64 KiB on fresh disk4 clusters, actual `CreateDataWriteClose` paths, zero failures and independent RF3/cleanup/durability checks. Require 2/3 positive pairs and paired median >=5%; otherwise record BELOW_GATE and continue to the next structural reduction instead of changing the gate. Measure fresh reads, Raft ranges, domain payloads, RF3 PUTs and native Sync separately. Keep 20.54x, cross-host, SIGKILL/reopen and physical power loss OPEN.

2026-12-02 Next: after committing the Authority exact batch proof API, wire the whole-file final placement+namespace range through placement `PublishBatchWithProof`, a proof-aware namespace engine capability and core `PreparedExternalCommit` post-publication durability. Only an exact proof may omit the extra fresh read and native metadata Sync already completed by the range; any stale proof, intervening mutation, orphan pending, unsupported engine, cancellation or ambiguity must take the original `SyncMetadata`. Prove one-use/revocation, later-commit fallback, panic/recovery, crash replay and unchanged Lease/CAS/RF3/native Apply semantics before endpoint A/B. Keep the entry-gate A/B and 20.54x/cross-host/power-loss status separate.

2026-12-02 Next after full-gating the bounded Meta create batch: add a core `PrepareCreateFiles` batch that holds topology/quota barriers once, reserves every member's quota with reverse pre-proposal rollback and conservative unknown-outcome accounting, and publishes all Handles only after the one exact namespace sequence succeeds. Then add a Files create+lease+prepare group API with a hard K bound, per-file outcomes and fail-closed unknown handling. Do not treat one namespace payload as one cross-domain native transaction; RF3, Lease/Fencing/CAS, native Sync and per-file Close remain. Only later run a corrected exact-ELF A/B with legal fallback accounting. Cross-host, SIGKILL/reopen and power loss remain OPEN.

2026-12-02 After core batch create is gated: implement Files `CreateDataWriteCloseBatch` (hard K<=8) that prepares all namespace creates and quotas under one control request, uses existing batch writerlease acquisition in one ordered Authority range, uploads per-file RF3 waves, and keeps per-file final mapping/Close results. Do not share one tail proof across K; final publication remains per file or later gains its own bulk command. Unknown ACKs must retain every created handle/lease and never replay scalar. Cross-host, SIGKILL/reopen and power loss remain OPEN.

2026-12-09 Next: coalescing 的产品配置接线已完成（默认关闭，config/flags/TOML + 生产 Open 应用与 ENOTSUP 测试）。下一步按用户关心的五条线：先在真实多进程 FUSE 负载上做 1k/10k（以及可用时的 100k，受 1,000,000 文件/操作上限约束）old/new 对比，再决定是否默认开启窗口；不要只凭 4K 同进程 fixture。随后 HashiCorp follower serving-drain barrier + leader forwarding，之后生产 operator/systemd/K8s supervisor、审批审计，再用该 supervisor 组合 started-rollback；RAID/EC 做有界 100k 长稳态重建矩阵；direct/session 24h 与动态成员组合。跨机、物理掉电、正式性能仍是外部阻塞。注意 started-rollback 的产品边界：migration hold 已 retire activation，普通 drain begin 会 fail closed，组合需要新协议而不是旁路 Active。

2026-12-09 Next: 产品路径 A/B 完成（1.36x @8 线程同一 parent、低并发与目录分散退化、独立进程无收益）；默认保持关闭。下一步写路径只在**真实 FUSE/Afero 挂载**上做 off/on（多应用进程经同一 mount 进程的单 Client），并明确热点父目录假设；若要做跨 parent 聚合，必须新服务端语义 + 崩溃前缀证明，不能扩窗口。之后按用户优先级回到 HashiCorp follower serving-drain barrier + leader forwarding（需设计内转协议，不是旁路 Active）、生产 operator supervisor/审批、started-rollback 组合；RAID/EC 有界 100k 长稳态；direct/session 24h 与动态成员。跨机、物理掉电、正式性能仍 OPEN。产品配置开关：`--client-whole-file-coalesce-window/max`（默认 0 关闭）。

# # 恢复与下一步

- 2026-11-24 weighted 写事务已移除重复本地读屏障并完成 disk4 current-only 1k 对照；下一步仍需正式 old/current 声明矩阵、真实端口隔离与 HashiCorp/Meta rollout，不能用单轮 +8–10% 诊断替代资格。

- 2026-11-24 `cmd/auth` HashiCorp command integration gate 已通过同机 TCP/mTLS 三节点启动、故障转移和无多数派拒绝；下一步仍需 Meta 同层接线实测、真实端口隔离与跨物理机 rollout，不能把该 gate 当跨机资格。

- 2026-11-24 HashiCorp 写路径已去掉每次事务前重复的本地 `ReadBarrier`，保留 quorum `VerifyLeader` 和 term-bound proposal；需在提交后用 disk4 隔离目录复测真实三 Meta/RF3 Data 小矩阵，记录结果但不能称正式资格。读屏障和 activation 仍不可删。

- 2026-11-24 `e04a3a2` Authority committed apply transaction 已完成整仓 test/vet/build、Authority race、三进程 HashiCorp failover 和 netns smoke；disk4 1×1000 old/current 配对已记录为诊断，仍不是正式资格。下一步继续 HashiCorp operator-owned native copy/跨物理机 rollout，或按资源窗口运行正式 2×(1k,10k) verifier 矩阵。

- 2026-11-24 `67490fe` 已提交 core durable-generation 去重并通过整仓 gates；disk4 已完成 1×1000 的 legacy/current 配对诊断（report `/srv/compactfs-xfs/disk4/cpfs-gen-formaldiag-67490fe-run2.json`）。下一步若要形成正式旧/新结论，仍需按声明矩阵运行 2×(1k,10k) 并由 verifier 核验 provenance；继续降延迟必须先处理 weighted Meta/Raft/bbolt/RPC 的 group-commit 边界，不能删 Sync 冒充收益。
- 2026-11-24 migration executor/rollback 已完成独立 Authority 目录 staging 证据；下一步是将 native domain copy 作为显式 operator-owned 阶段接入 migration runbook，再做真实端口隔离/多数派丢失矩阵。当前 destination 首次 HashiCorp Start 会自建 `hashicorp/` raft store，不能把 executor 的 authority DB stamp 当成迁移完成或跨机资格。
- 2026-11-24 netns/veth 多数派回归已通过并有 guardian 清理；下一步仍需跨物理机/真实受控网络环境资格，不能把同机 netns 结果升级为跨机或掉电证据。
- 2026-11-24 Meta/Auth 已补齐显式 `[meta|auth.consensus]` 与 `--consensus-*` engine override；下一步仍是 operator-owned native domain copy、真实端口隔离/多数派丢失和跨物理机资格。override 只组装 HashiCorp identity/TLS，不自动迁移 marker 或 native 数据。
- 2026-11-24 verifier 矩阵参数化完成后，默认 3×(1k,10k,100k) 行为保持；下一步若取得空窗，从新的 clean HEAD 按声明矩阵重跑旧/current，并独立核对 coordinator provenance、raw/client 保留和 runtime 清理。2×(1k,10k) 仅为静态 fixture，不能当性能资格。
- 2026-11-24 verifier 已支持显式 current commit/tree 绑定；下一步可在 disk4 隔离目录按当前 clean HEAD 运行 2轮×(1k,10k)，但此前 100k 与正式 3×3 仍保持 `INCOMPLETE`，未取得资源窗口前不启动长跑。

- 2026-11-24 Meta/Auth 已能从显式 cluster JSON 或 TOML/CLI 选择 HashiCorp Authority、加载 pinned mTLS 并调用 `StartHashiCorpRaft`；默认仍 weighted。offline migration executor 已消费 `authority-migration.json`、校验 source cut/head hash、写入 destination applied stamp，并以 quarantine 完成可审计回滚；下一步是把 native domain copy 作为 operator-owned 停机阶段接入 runbook，再做真实端口隔离和跨物理机资格测试。动态成员、证书轮换/吊销仍未提供。

- 2026-11-24 HashiCorp Authority runtime API 已接线并完成定向/三进程 loopback 证据；生产 cluster JSON 组装也已提交 `2266306`。该历史条目之后转入离线 migration executor、applied stamp/回滚演练和真实网络隔离矩阵；TOML/CLI override 已在后续提交补齐，动态成员和跨物理机资格仍未完成。

- 2026-11-24 `/data1` 复核结论：不再有可自主回收的大块。下一步只有两类：停止 PID 2438337 后迁移 1.20 TB `datanext2`（disk4 尚有 2.9 TB），或与写入方协调 `tiered-vgpu` 的 stop-write；两者都需要服务所有者决定，不能由本仓库单方面处置。

- 2026-11-24 core create 锁序已修复（`fix(core): take topology gate before quota barrier in create`）：`topologyMu` 必须先于 `quotaSync`。除非同时改掉 orphan reaper 与写回/staging 错误路径的锁内 `reconcileQuota`，任何把 create 改成反向获取的“优化”都会重新打开死锁。下一步仍是 HashiCorp Authority engine 生产接线与正式旧/新 3×3 对比，之后才是 write 路径的 group commit。

- 2026-11-24 quota 覆盖顺序已修复（`903b366`）。下一步可继续小写路径：单 Raft group 串行 apply 与每 entry 多次 bbolt 持久提交仍是主因；任何 group commit 必须先证明不改变“确认即持久”的边界，并保留现有的配额保守性（可暂时多计，不可低计）。

- 2026-11-24 小写路径已完成一轮 profile+优化（c=1 +9.77%，c=8 +10.81%）。下一步若要继续降延迟，必须先证明 comparator/group commit 或批量 durable fsync 不改变确认边界；单一 weighted Raft group 的串行 apply 与每 entry 多次 bbolt 提交仍是主因，不能靠去掉 Sync 换吞吐。

- 2026-11-24 Authority 迁移清单已并入 main（`7dfd7c8`）。HashiCorp engine 接线（FSM hooks+认证传输+目录门禁）已完成并通过 loopback 多进程证据；下一步只做 `cmd/server`/`cmd/auth` 的显式配置启动接线，以及离线 executor/回滚演练，在此之前生产默认仍 weighted。

- 2026-11-24 HashiCorp authenticated transport 已并入 main（`f0cc6cc`），并由 Authority runtime 显式接线；下一步是生产 CLI/TOML 强制 `SecureTransport`、迁移 executor 与切换演练，二者都不能用本机 loopback 结果代替。

- 2026-11-24 Authority FSM adapter 已并入 main（`280d33e`），runtime 已通过 `StartHashiCorpRaft` 接到 transport 和静态成员；下一步做生产 Meta/Auth 组装接线，再实现离线 migration executor/回滚。生产 Meta/Auth 仍未切 HashiCorp，三节点证据仍是本机 loopback。

- 2026-11-24 `rename_entry`（`a8e132b`）与 inode 路径 `rename` 都已完成状态锁边界：目标 idle close、源 Sync 和 core rename/CAS 都不再持 `Server.mu`，源 `f.mu` 保持到提交结束。下一步转向仍持状态锁的 `direct.begin`/`direct.append`/`direct.commit`：lease map、plan table 与 write epoch 的所有权，以及探测后新 lease 与 namespace mutation 的重叠契约，需要先写清楚再动代码；不能把单机测试外推为 Raft 写所有权或吞吐证据。

- 2026-11-24 Authority engine 目录门禁已并入 main（`fa15c61`）。下一步从该门禁之后只做一项：Authority FSM participants 的确定性 command/apply/snapshot 接线；authenticated transport bridge 和持久 migration manifest 仍须独立切片，不能把本步 marker 当迁移 manifest、认证或生产能力。HashiCorp 仍不是生产默认。

- 2026-11-24 `unlink` 状态锁边界已完成并提交 `34a57cb`：真实 `core.Unlink`/条件 CAS 与可重试的 retiring `CloseLocal` 都不再持 `Server.mu`。下一步处理 `rename_entry`：源与目标可能各有一个 shared file、Exchange 必须保留两侧 DataFile，需先定清锁序与目标替换的失败回滚；之后再处理 `rename` 的 `Sync(f.mu)` 与旧名字 tail flush。不能把单机测试外推为 Raft 写所有权或吞吐证据。

- 2026-11-24 HashiCorp static-group binding 已完成并待提交，下一步不是直接替换生产 Raft：先补 Authority engine ID/version 与双向目录拒绝、authenticated transport bridge、Authority FSM 和持久 migration manifest。标准配置日志不含 group/generation，同成员集跨组仍需 transport/group fence。

- 2026-11-24 `open` 状态锁边界已提交 `d8c15e8`。`create_data` 已由顶部新条目接手；下一优先是 remove/rename/unlink 的慢路径，不能把单机 retiring mutation 测试外推为 Raft 写所有权或吞吐证据。

- 2026-11-24 Authority engine-neutral snapshot image 已实现（未提交）：weighted v2 仍逐字节兼容，`CPFSAIM1` 只作独立可选 codec，v1/base/restore 路径保留。下一步做 source-neutral 离线迁移设计时，必须另增持久 no-replace manifest/digest registry 才能发现相同 source/cut 的分叉；不得把 codec digest 当跨调用 fork 证明，也不要直接接生产 HashiCorp/RPC。

- 2026-11-24 `link` 状态锁边界已完成（未提交）。下一步继续审查 `Server.handle` 中仍跨 core 持 `s.mu` 的 `remove`/`rename`/`unlink`/`rename_entry` 与 open/create_data：`remove`/`rename` 需先解决共享文件 `f.mu`+`CloseLocal` 的所有权和锁序，open/create_data 需要 pending handle 预占；不能用 link/xattr 模板直接搬移。共享 worktree 的 authority snapshot 改动仍在进行，本步干净证据来自 `git archive 3a8e8d0` 叠加。

- 2026-11-24 `block.geometry` 状态锁边界已完成并提交为 `3a8e8d0`。下一步继续审查 `Server.handle` 中仍跨 core/Store/Authority 持 `s.mu` 的 mutation（`link`、open/remove/rename/unlink 等）；direct begin/append/commit、session close/Quiesce、全局同步与 Store/Raft 提交保持原门禁。

- 2026-11-24 `/data1/models` 已可恢复迁移到 disk2，archive/restore 双份验证通过且不得删除；下一步若继续清理，必须先由活动服务所有者停服并确认，不能仅凭目录名或空 fd 扫描迁移 `datanext2`、`tiered-vgpu`、jcache、media-gateway 或 FPGA/QZ。恢复模型根前须停写、验证固定清单/manifest/archive，再原子替换 symlink。

- 2026-11-24 Authority 命令 codec 已完成，下一步保持 `CPFSAUS1` v2 权重快照字节不变，抽取 engine-neutral 的内存 snapshot image；若增加独立 neutral wire format，必须另行版本化并由 golden/真实 capture roundtrip 证明 weighted wrapper 逐字节不变。命令 envelope 不得进入 snapshot journal，source identity 也不能被当成目标写权限。

- 2026-11-24 `setxattr`/`removexattr` 的状态锁边界已完成。下一步继续处理 `Server.handle` 中仍跨 core/Store/Authority 持 `s.mu` 的 `link`、open/remove/rename/unlink 等 mutation；direct begin/append/commit、session close、全局同步和 Store/Raft 提交保持原门禁，不能把本步的单机并发测试外推为 Fencing 或吞吐证据。

- 2026-11-24 `/data1` 已回收唯一可停用的大型 xfstests 草稿，`/data1` 剩余约 2.174 TB 的主体仍是活动 `datanext2`/`tiered-vgpu` 与受保护模型/FPGA/jcache/media 数据。下一步若还要显著降占用，只能由对应服务所有者停服并批准迁移目标；不得直接删除 archive/restore，也不得把该 1.38 GB 释放外推为 `/data1` 已清空。

- 2026-11-24 `utils/hashicorpraft` adapter 已通过独立复审并提交，下一步不是直接替换生产 Raft，而是先定义 Authority 命令与 snapshot payload 的稳定版本/迁移/回滚，再把 namespace、placement、writerlease participants 接成确定性 FSM；之后必须用真实独立进程覆盖生产启动、leader kill、follower 追赶、snapshot 安装、日志损坏和 watermark。动态 membership、TLS/ACL、source-neutral 旧 weighted journal 迁移仍为硬前置。

- 2026-11-24 `inode.release`/`inode.retain` 与 namespace `create`/`mknod`/`symlink` 的状态锁边界均已完成。下一步继续审查 `Server.handle` 仍跨 core/Store/Authority 持 `s.mu` 的 mutation 路径；`link`、xattr 写及 open/remove/rename/unlink 仍保留原门禁，core reference Close 与取锁后的关闭仍不可取消，也不构成多节点 fencing 证据。

- 2026-11-24 old/current 单 Writer 对比的 provenance 工具已加固并通过 Python 41+58 项测试。下一步必须从 clean HEAD 用纳秒 producer 做正式 3×3，并独立验证 coordinator、raw 和 retained client；在此之前历史 `INCOMPLETE` 不变，也不得引用旧吞吐数字。当前代码优先项是 files 包状态锁边界与 Authority FSM 接线。

- 2026-11-24 `setattr` 缓存命中路径的状态锁边界已完成。下一步继续审查 `Server.handle` 中无缓存 inode 的 `setattr` 与 namespace remove/rename 的串行边界，以及其他仍持 `s.mu` 跨核心调用的方法；`remove/rename/create/open/unlink` 及 Store/Raft 提交路径仍是全局串行热点。HashiCorp adapter 的独立审查项已修复并单独提交，下一步做 Authority FSM 接线。

- 2026-11-24 `direct.read` 状态锁边界已完成。下一步继续审查 `Server.handle` 中仍跨越 Store/Data/Sync 的 per-lease 写控制路径；`direct.begin/append` 因 lease map、plan table 与 write epoch 必须保持状态门禁，不能用读路径的短锁方案直接搬移。HashiCorp adapter 已单独提交，下一步做 Authority FSM 接线。

- 2026-11-24 小载荷 100k evidence 已完成并明确标记 `INCOMPLETE`；不得把 producer success 或数值重建升级为性能/持久化资格。下一步从 clean HEAD 完成版本化 HashiCorp Authority 接线、真实独立进程故障矩阵和另一次身份独立的当前份 benchmark；1M 只在资源门禁满足时单独运行。

- 2026-11-24 全局 filesystem-sync barrier 已通过目标/race/整仓门禁。下一步继续只读审计 `sync_metadata` 的状态锁边界，若发现可独立修复的长时间核心调用，按同一 mutation-barrier/失败回滚原则单独实现；不得把全局 Sync 完成误写成跨节点 fencing 或 backend 持久化语义变化。

- 2026-11-24 `/data1` 归档执行器已补齐挂载/活动引用、原子 manifest、no-atime 与稀疏复制回归。下一步先对用户明确要求清理的 `/data1` 重新做只读尺寸/活动引用核验，优先把非活动大块整根复制到有容量的其他盘、校验并进行 restore drill；源删除仍须单独确认清单与 SHA、满足 source quiescence，不能触碰活动 `datanext2`/`tiered-vgpu`/jcache/media 与受保护证据。

- 2026-11-24 第二批 `/data1` 迁移已落地：`codex-ai-suite-20261119`、`ai-bench`、`codex-ai-ckpt-20261119`、`Vitis_Libraries-2021.1` 现为指向 disk1 归档的兼容 symlink，archive 与 restore 双份均 2,213 entries 全量验证；`/data1` available 增至 1,663,139,602,432 B。下一步继续从 `disk2`/`disk4` 的隔离根运行、不要写回 `/data1`；若还要迁移，只能重新扫描活动引用和所有者，活动/模型/FPGA/xfstests 仍需单独边界。

- 2026-11-24 `metadata.changes` journal read 已从 `s.mu` 移出并完成真实长轮询回归。下一步接续 `utils/raftstore` 的版本化 HashiCorp engine，等待 100k evidence 自然结束；`/data1` 只读审计确认当前没有无需用户决策即可删除的 >100MiB 根，AI 三根合计约108GB需明确授权后才能可恢复迁移。

- 2026-11-24 RAID/EC 八布局已在 clean `9c9b16d` 真实 PASS，且 `9c9b16d..95d8585` 对 Array/backend/chunk/runner 产品路径无 diff，矩阵第12项已回填。剩余工作是 generation/epoch 解决未确认写可见性、双成员 rebuild、全布局压缩/去重、物理盘/跨机与 metadata backup 交互；任何 Array/格式/runner 变化都要求重跑。下一步从已提交 HashiCorp adapter 做 Authority FSM 接线和全仓门禁。

- 2026-11-24 下一步把 `utils/raftstore` 从持久化原语推进为显式版本化的 `hashicorp-raft-v1` engine：先在隔离目录持久 engine ID/format，复用现有 Authority Apply 边界接 FSM，并让读取 weighted journal 或反向打开新 store 全部 fail closed。必须补齐 source-neutral 离线迁移和回滚测试，再启动三/五独立进程 TCP 集群验证 term/log/commit/applied/snapshot/compaction/membership 与 leader 故障；当前同进程三节点测试和 SIGKILL store 测试都不够资格。

- 2026-11-24 历史入口 `34319c7` 的后续串行工作已完成：Array 混合 tombstone fail-closed、`/data1` 分批归档、HTTP 410→ESTALE、session.close 锁外关闭、Quiesce/metadata-sync barrier、RAID/EC 八布局 `9c9b16d`、后续 `direct.read`/`setattr` 短锁及 `utils/hashicorpraft` adapter 均已提交。当前优先项是接生产 Authority FSM；100k evidence 已结束且资格为 `INCOMPLETE`，不能回填为性能 PASS。

- `TestMetadataReplicaServerAuthenticatedStreamCancelAndReopen` 的 2026-11-23 单次时序失败未复现：精确测试 `-count=300` 与整个 `TestMetadataReplica` 族 `-count=50` 均 PASS（4.835 s / 2.140 s）。仍保留为低概率观察，不删除断言。

- 本步父提交 `7460e0a`；Stat、同 inode rename、报告修复、历史覆盖更正、HTTP 写计划进程内代次及 Array 混合 tombstone 均独立处理，并保留 `5098761` 失败证据。下一步处理 `file.close*` 服务端等锁取消及 `TestMetadataReplicaServerAuthenticatedStreamCancelAndReopen` 单次时序失败；保留用户已有 benchmark/verifier 文件和他人未提交 close 工作，不得混入本步。

- `/data1` 46 个固定旧 CompactFS 测试根已归档、校验、演练并精确删除（`/data1` used −606,199,808 B），顶层尺寸图确认剩余 90% 是活动 `datanext2`/`tiered-vgpu`，其他大块均受保护；继续清理只剩策略保护的 `compactfs-xfstests-full-5yu7jf78`（1.5 GB）与 MB 级零散草稿，需用户明确批准。新工具 `scripts/archive-data1-roots.py` 已提交（8 项回归）。归档与 restore 都在 disk4 `/srv/compactfs-xfs/disk4/data1-cleanup-20261124a.0Ju29uaj`，不得删除。

- 已启动 disk4 新 100k evidence，路径 `/srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/`，基线 `db20639`、256 B data / 64 B append；它自然退出前只可报告 RUNNING，续接时从安全解析的 stage 标记检查，不打印日志内身份或完整命令。若退出，核验三件套及 8 个自有节点 PID/starttime 和 8 端口，再记录实际覆盖；失败产物不得重建伪造。它的 100k create/delete/rename/random read 仅 c=32，1M、100k 写/append 与多物理机不在此 profile。

- 2026-11-23 `rename_entry` CAS 同 inode/零 refs 目标重复加锁修复已验证，必须继续保留真实 CAS 版本检查；兼容 HTTP 旧写计划跨 direct lease 的进程内代次拒绝也已覆盖独立 writer 子进程，但不等于跨 leader 持久 fencing；HTTP 后台写回必须把所有权落实到真实元数据提交或严格模式 fail closed。另行处理 close 持 `s.mu` 等待 `f.mu` 不可取消的问题，以及客户端同句柄锁自身不响应 context 的独立边界。

- `5098761` 正式 evidence 的 producer 在 special stage 无 `setup_only` 时报告生成必定 KeyError，已停止该次自有 run 并保留工作目录，不能当 PASS。报告修复已提交；需从 clean HEAD 在独立新目录重新运行，并核验全部自有节点/端口退出。100k 指文件/操作数量，不要求大 payload；小 payload 和运行配置必须如实记录，不能混同对象数与字节数。

- 2026-11-23 `read.plan/write.plan` 已具备短锁 admission、pending 容量、签票后 session/handle/lease 复核；下一步优先处理 per-lease `direct.lookup/prepare/publish` 所需的 lease operation pin/撤销排空，不得复用本步 read-only 快照方案直接移出可变 lease 对象。Commit、file close、session close/Quiesce、Store/Authority 提交继续保持原门禁；benchmark 结束后从 clean current HEAD 单独做正式 before/after。

- 2026-11-23 handle-data 并发边界已落地并通过目标普通/race/vet/Pure Go build。下一步按同一“短锁 admission + 持 f.mu 后释放 s.mu”模式处理 `read.plan`/`write.plan`，再单独处理 per-lease `direct.lookup/prepare/publish`；`file.close*`、direct commit、session close/Quiesce、全局 sync 和 Store/Authority 提交继续保持原门禁。正式 evidence 结束前不做性能资格；之后必须用同一数据集和干净 HEAD 对 before/after 记录 p50/p95/p99、CPU、RSS/GC 与操作吞吐，不能用本轮重叠窗口测试代替。

- 2026-11-23 锁审计和 Raft 成熟性审计已固化。下一项代码优先为 session/handle/plan/file 增加 operation pin，再处理 per-plan 数据路径；Raft 成熟引擎不能作为本步局部修补，必须先实现 engine ID/version 与 fresh equal-weight 配置拒绝，再做 source-neutral 离线迁移和完整 conformance，当前仍属于真实重大未完成项。

- 2026-11-23 状态只读并发已落地并完成全包普通/race 回归：下一步为 session/handle/plan/file 增加显式 operation pin 与代次，再移动 `file.sync/flush/fsync`、`read.plan`/`write.plan` 和 per-lease `direct.lookup/prepare/publish`。不得在 pin/排空完成前移动 `direct.commit`、session close/Quiesce 或 Store/Authority 提交；也不要仅凭代码变化宣称吞吐改善，必须等当前 evidence 结束并用同一数据集做 before/after。

- 2026-11-23 Gate 外移已提交前验证：下一步在同数据集当前集群上做 Gate 路径 A/B，并把 Store/Authority 提交全局串行作为下一个优化目标；不要仅凭 Gate 等待不再占 `s.mu` 宣称整体写吞吐提升。

- 2026-11-23 old/current 3×3 的原始 workload 已完成但 verifier 非合格；下一步只能从新 clean HEAD 用纳秒 producer 重跑，并在 producer 发布 coordinator SHA/argv、保留可重哈希 client ELF。重跑前仍须确认无 benchmark/FUSE/RAID/回环重负载；完成后启动 runtime probe、核对 18 raw、三处时间边界消失和 `status=pass`，再从同一 commit 绑定单机/兼容 smoke。不得改写本次 `edd2ee...45bf` report 或 `bc5d2d...6dc87` verification。

- 当前主线 strict 远端双 FUSE 矩阵已有 clean `ef98deb` 的真实 PASS；后续应保持该 harness 的真实运行门禁。仍需单独实测正 metadata TTL 的两层陈旧窗口、本地 cached FUSE 对另一导出/挂载的页失效、Afero/NBD 外部 writer 和跨主机 NBD。不得把本次 TTL0/DIRECT_IO 结果回填到这些路径。

- 2026-11-23 `/data1` 六个精确注册 worktree 已整根归档到 disk4 并解除注册，源根和 Git admin 均 ABSENT；归档 `/srv/compactfs-xfs/disk4/data1-six-worktrees-20261123T123733Z.5_xa4wrr` 与 restore 副本均不得删除。后续不得重新清理这六个路径；其余 worktree 仍须逐个核验 Git identity、dirty payload、引用和活动 fd，不能把“已有一个批量成功”外推为通用 `--force` 删除。记录见[迁移报告](../../docs/data1-six-worktree-relocation-20261123T123733Z.md)。

- 固定 raw 单叶优化只完成进程内协议 A/B，下一步须在 disk4 cache 双挂载与正式 benchmark 退出后，用同一 clean-head 数据集做 c=1/2/4/8/16/32 三 Meta/RF3 对照并记录 control RPC、Data PUT/fsync、p50/p95/p99。随后优先按文件/会话拆分 `Server.handle` 的全局 `s.mu` 覆盖，保留 commit admission 和同步门禁。

- 紧急防再犯：不要递归 `du`/`find`、读取 `/data1` 链接或打印完整进程 argv；此前多次误操作和临时 benchmark key 泄露已在[审计记录](../../docs/data1-manual-audit-atime-20261123.md)注明。仅观察已知自有 PID 的 `pid,ppid,comm,stat,etime`；结束后核验自有端口/进程停止。最终性能资格必须披露 19:09–19:12 的递归读取与六项未限优先级测试等重叠。

- 共识验收仍须处理现有自维护加权 `utils/raft` 与成熟 Raft、在线成员变更的差距。已核查上游许可、发布、接口和 Go 版本；先在隔离环境验证 HashiCorp Raft v1.8.0 + Go 1.25 兼容 store 的实际组合及 etcd Raft v3.6.0，再实现新组持久 engine ID 和格式门禁、source-neutral 迁移与回滚；不得将当前选主实测包装为成熟引擎或无迁移代价地替换旧卷。

- 验证并分开提交当前未提交的只读 relocation verifier、访问时间记录、远端 FUSE 修复和真实双挂载 harness；每步先做相应测试、敏感信息及暂存差异检查，完整 Go test/vet/Pure Go build 在 formal benchmark 退出后执行。`verify-data1-relocation.py` 永远不能授权搬迁、交换或删除；候选尚未做真实迁移和崩溃恢复演练。

- 完成当前未提交远端 FUSE 目录修复：复审 `export/fuse/{directory.go,raw.go,remote_directory_coherence_test.go}` 的 cookie/重放、失败重试和零 NodeId 与真实 Linux FUSE 协议；补真实 strict 双挂载的慢目录读取/属性修改/删除/同名重建及内核读回，记录正 TTL 的两层窗口和性能代价，不将 raw/race 测试作为真实挂载 PASS。正式 benchmark 结束并完成 verifier 后，再在空窗执行真实 FUSE、全仓 test/vet/build 与逐步提交；不要覆盖其他代理的未提交 harness。

- 正式 benchmark 自然退出后，确认对应隔离集群进程均已退出、临时测试 mesh key 不再用于活动监听；不要复制或输出完整进程 argv/测试凭据。`/data1` 只使用 `df` 和已验证无 atime 副作用的定向预检，不再执行普通递归 `du`。

- 2026-11-23 safe-P 主归档 `/srv/compactfs-xfs/disk4/data1-safe-p-20261123.92xlFs0V` 和 `restore/` 演练副本均保留；主归档是 14 个源根的数据所有者，不得删除。`/data1` 仍约 2.28 TB used，主体为活动/受保护数据；继续扩容只能重新审计并明确归属，不能把本轮 3.28 GiB 的回收称为清空。归档恢复需先停写并对 `source-final` 做零 mismatch 复核。

- 本轮人工 `du` 遍历 `/data1` 和候选 `os.walk`/`readlink` 在 relatime 下可能更新目录/符号链接访问时间；没有操作前 atime，不能声称未修改元数据，也不得试图猜测恢复。后续对源只用经过审查的 `O_NOATIME` 预检，并保留无锁/TOCTOU/进程别名的局限；见[记录](../../docs/data1-manual-audit-atime-20261123.md)。

- 2026-11-23 历史 RAID/EC `766eae3` 的 divergence 语义已被后续 fail-closed 取代；修正 runner 后已在 clean `9c9b16d` 完成八布局真实矩阵 PASS（8/8 layout、86 objects/117,747,172 bytes、EC FUSE+direct、零残留），且其后 Array 产品路径无 diff。历史 `766eae3` 只保留为演进证据；未确认写可见性、双成员 rebuild、全布局压缩/去重和物理盘/跨机边界仍未闭合。
- 2026-11-23 Array 的进程内与真实独立子进程分叉防护均已覆盖；下一步仍需补 primary record 发布后、副本复制中、part 删除中三个持久边界的 SIGKILL 矩阵，并验证停写恢复流程能从归档/权威副本收敛。不要把子进程直接写旧 record 的负控写成旧二进制在线互操作安全证据。
- 2026-11-23 `/data1` B 批已完成，归档 `/srv/compactfs-xfs/disk4/data1-b-evidence-20261123.mtw7Fi` 与 cleanup 日志 `/srv/compactfs-xfs/disk4/data1-b-cleanup-20261123.mtw7Fi` 是当前数据所有者，不得删除。下一步若继续扩容回收，只能重新审计 C 级证据生命周期或另行获得明确授权的活动/用户数据迁移；不得把受保护 jcache/datanext2/media-gateway/tiered-vgpu/AI/models/FPGA/xfstests 当垃圾。
- 2026-11-23 audit-2 的 4 个 SAFE 文件已归档到 `/srv/compactfs-xfs/disk4/data1-safe-audit2-20261123T1648Z.BkuVMCJQ`，唯一空 `__pycache__` 已精确移除；4/4 SHA、元数据清单与恢复演练 PASS，删除侧为 27,659 logical bytes/32,768 B allocated、inode -5。紧邻 df 观测 -65,536 B，但 formal benchmark 同时写入，不能全部归因本批；归档是数据所有者，不得删除。UNKNOWN、worktree、symlink 及用户/AI/FPGA/xfstests 等保护边界均未触碰。
- 2026-11-23 Array 现在对 divergent live records、tombstone 与不同 live 的歧义、以及变更期间任何选中成员 record Get/parse 失败均 fail closed；真实 Local 回归已覆盖六成员顺序、旧 tombstone 晚于已确认重建、未读成员和显式全成员权威副本恢复。下一步必须用真实写入故障/独立旧进程制造同一现场（而不只直接写 record），验证读/写/Repair 均拒绝，再按停写和完整 record 全成员发布流程收敛；并补 primary 发布后、副本复制中、part 删除中的 SIGKILL 矩阵。该保护不改 CPFSAO01，仍无 generation/epoch，不能外推为已选最新版本、旧二进制互操作或物理盘安全。
- 2026-11-23 远端 FUSE strict capability 已 fail closed；下一步在隔离卷启动真实三 Meta/三 Data 与两个独立 FUSE mount，用独立 helper 覆盖旧 FD 的 pread/fstat、rename/unlink/recreate、truncate/O_APPEND 和双挂载严格读回。不得把当前单元测试外推为跨挂载缓存一致 PASS；本地 cached FUSE/Afero/NBD 的外部 writer 页失效仍是已知缺口。
- 2026-11-23 `c7cf0d6`/`f584d45` 后，正式 3×3 由旧 producer 的旧源码副本完成；独立 verifier 最终输出 `INCOMPLETE`，三处整秒边界无法证明先后，不能把旧报告改写为 PASS。后续最终 HEAD 正式复跑必须重新固定 commit/tree、使用纳秒 producer，并发布 coordinator SHA/argv、保留可重哈希 client ELF。详见[非合格资格](../../docs/old-singlewriter-formal-3x3-incomplete-20261123.md)。
- 2026-11-23 `39d19bb`/`6bb232d` 已提交 replicated replay Sync 与 durable capability；跳过 external-commit 后续 Sync 的未提交候选已因改变错误语义撤回，不再执行其 A/B。未来若重新研究，必须先定义可接受的独立健康/队列及新发 fsync 错误契约并设计测试，再考虑真实性能对比；当前发布后保留完整 Sync，见[回归](../../docs/metadata-external-sync-boundary-20261123.md)。

- 2026-11-23 `/data1` 扩展审计和 B 级执行记录已保存为 [B 审计](../../docs/data1-b-evidence-cleanup-audit-20261123.md)与[执行记录](../../docs/data1-b-evidence-cleanup-20261123.md)。B2/B1/B3 已按整根 wrapper+admin+bundle 归档、双向 SHA/metadata/hardlink 校验、no-replace 发布、无 `--force` worktree 解除和 manifest 精确删源完成；后续只能从归档做恢复演练，不得删除归档。

- 2026-11-23 `/data1` A 级清理已完成为可恢复归档 `/srv/compactfs-xfs/disk4/data1-safe-r-20261123T062319Z-3c2135ae`；B 级三个 old smoke evidence 根也已完成归档到 `data1-b-evidence-20261123.mtw7Fi` 并解除 registered worktree，三源路径 ABSENT。两个归档都是当前数据所有者，不得删除；C 级保持文档/证据引用保护，D 级活动用户数据不触碰。详见[执行记录](../../docs/data1-b-evidence-cleanup-20261123.md)。

- 2026-11-23 `e67b933` 的 Authority drop-writes proof 已静态闭合，下一步仍必须等正式 old-singlewriter benchmark、FUSE/RAID/NBD/VM/profile 等回环重负载全部退出后，才在 `/srv/compactfs-xfs/disk4` 串行执行 `namespace`/`snapshot` × `fsync-error`/`drop-writes-crash-reset` 各三轮。每轮必须 `success=true`、`cleanup_safe=true`、空 errors/cleanup_errors、command/event chain 成立，终态 loop/mount/dm/mapper 为零；不得用 Python 67 项或 dry-run 替代真实 PASS，也不得外推物理掉电/torn write。

- 2026-11-23 正式 verifier 的 raw→最终数值链已由 `d4fd9fd` 闭合，33 项 verifier 和37项 compare 回归通过。正式 3×3 完成后，最终 verifier 已核对 56 个 artifact、18 份 raw、27-stage topology、抽样读回、数值重建和进程/端口/挂载清理；但 r2 n=10000、r3 n=1000、r3 n=100000 三处整秒边界不可判定，producer 未发布 coordinator SHA/argv，因此结论为 `INCOMPLETE`。`--skip-runtime-probe` 只可作单元测试，不能写入最终资格 JSON。

- 2026-11-23 Authority 块层真实矩阵前继续补齐 fail-closed 门禁：非空 `observation_errors` 已拒；下一步必须加入独立 drop-writes sentinel/效力控制、从实际 unmount/mountinfo/dm/backing 观测派生 reset proof，并扩展 ACTIVE_WORKLOAD_MARKERS 覆盖 compare-old-singlewriter/legacy、VM、NBD、arrays、gateway、weighted 等，同时避免把启动 runner 的祖先 shell 误报为活动负载。完成后补独立 report verifier，再等待所有 benchmark/FUSE/RAID/块层负载退出，串行执行 2 case ×2 scenario ×3 轮。

- 2026-11-23 正式 3×3 的 verifier 已按 `rename`/`delete`/`sync_reopen` 的 `ceil(scale/1024)`（1k/10k/100k 为 1/10/98）核对原始 stage，未沿用旧 smoke 的固定 1 结论；最终数值链和 action/count 检查通过，但整份运行仍因顺序证明和 provenance 缺口为 `INCOMPLETE`。若 client 或抽查间隔变化，必须同步 verifier、文档和独立常量测试后再验证。

- 2026-11-23 旧 Writer 的“v2 superblock”仅可作为离线升级门禁，不能 fence 已打开旧进程；不要在最终文档或验收中把它写成在线互操作安全。若未来实现，必须先完成停写/凭据撤销外部屏障、journal/备份、v1→v2 显式迁移、部分成员崩溃恢复、Repair/初始化拒绝隐式升级、Afero fail-closed、S3 条件写能力和 Local RAID1/RAID5/EC/旧 helper 真实混跑。当前不修改数组格式，保持旧卷兼容。

- 2026-11-23 `/data1` 第 m 轮保守清理已完成，归档 `/srv/compactfs-xfs/disk4/data1-safe-ab-20261123m.3nYyzuIv` 是当前数据所有者，不得删除。后续基准/profile/证据继续写 disk1–disk4；只有用户明确扩大受保护用户/AI/FPGA/xfstests/Multi-Writer 证据边界时，才能按单独审计、整根归档、SHA/metadata/硬链接复核和 df 增量结算继续迁移。剩余 2.286 TB 不是未审查垃圾。

- 2026-11-23 `85675b2` 已提交 Authority 块层故障证据加固：Go fixture 完整 namespace digest、CPFSAUS1 journal/receipt/tail/domain 校验、cold selected snapshot receipt、空 `close_errors`，以及 Python verifier 的 fsync-error 旧状态和 drop-writes reset 证明门禁。目标 Go 测试、Python 40 项、目标 vet、纯 Go build 和 dry-run 通过；真实 loop/dm/ext4 尚未执行。下一步在正式 benchmark 结束后从 clean source 运行 namespace/snapshot × fsync-error/drop-writes-crash-reset，每格至少三轮，要求 `success=true`、`cleanup_safe=true`、空 errors/cleanup_errors 和资源清零。

- 2026-11-23 `a896b9c` 的单轮 n=1000 smoke 已 PASS，证据已固定；绑定 clean detached `8f8c9b6` 的正式 3×3 后来完成，9 个 legacy/current 配对中 r2 n=10000、r3 n=1000、r3 n=100000 无法证明先后，且 coordinator provenance 未发布，独立 verifier 判为 `INCOMPLETE`。后续只能从新 clean HEAD 用纳秒 producer 重跑，保留可重哈希 client ELF 并发布 coordinator SHA/argv；不得引用本次 raw 的 100k 中位数作为正式旧/当前性能。保持 `/data1` 禁止使用；重跑前确认无 benchmark/FUSE/RAID/回环重负载，失败报告原样保留。

- 2026-11-23 `/data1` 第 l 轮选择性可恢复清理完成：46 个 leaf root、4,023 entries、3,088 regular files，归档到 `/srv/compactfs-xfs/disk4/data1-selective-20261123l.kAwyTv`。3,088/3,088 SHA-256 及 size/mode/mtime/UID/GID 一致，`checksums.sha256` 67/67 OK、`delete-failures.txt` 为空、selected/removed 清单字节相同；`df` 显示 `/data1` used `-550,596,608 B`、inode `-4,023`。没有触碰 datanext2、tiered-vgpu、AI/FPGA、xfstests、9 个注册 worktree 或既有归档；归档是当前数据所有者，不得删除。详见[清理记录](../../docs/data1-selective-cleanup-20261123l.md)与[精简 JSON](../../docs/data1-selective-cleanup-20261123l-summary.json)。

- 2026-11-23 `/data1` 已先提交两段可恢复迁移文档；此后只读审计结论维持“无其他自动 SAFE 大块”。不要删除 disk2/disk4 归档、57 个原路径 symlink 或受保护数据。后续 benchmark、profile、证据默认在 `/srv/compactfs-xfs/disk1`–`disk4` 的隔离根，全部完成后如需继续腾空间，必须先得到用户明确扩大 FPGA/证据边界。先记录并留存 n=1000 smoke，再从当前提交的新 clean detached worktree 串行运行正式 `3 rounds × 1000,10000,100000`；安静后再做最终全仓门禁。

- 2026-11-23 提交本轮 old-singlewriter 证据加固后，从该 commit 新建 clean detached worktree，先在全新目录做 dry-run；确认 current tree 绑定新提交、legacy 仍为 `f761ef6...`。随后用新输出路径先跑 n=1000 单轮 smoke（4 KiB payload、1 KiB append），核对 append/新写抽样、fresh work root、summary/manifest 与旧卷 root；PASS 后串行运行正式 3 轮、`1000,10000,100000`。任何失败 report 原样保留，不覆盖、不并发启动第二个 benchmark。

- 2026-11-23 `6c4e105` dry-run 已 PASS，下一项是在确认无其他 benchmark/FUSE/RAID/回环重负载后，在现有 clean detached review worktree 用同一参数显式 `--execute`，输出必须是 new file（不得覆盖 `reports/compare.json`）。运行前后记录 `date`、`df -B1`、负载进程、产品/helper SHA、3×3 轮原始报告与进程/端口清理；100k 是文件/操作数，4 KiB payload/1 KiB append。完成后单独资格化，真实结果出现前仍不得称旧/新性能已完成。

- 2026-11-23 old-singlewriter provenance/JSON 发布修复完成后，先运行 Python 24 项、benchmark Python 25 项、两个 Go helper 单测/vet，再提交独立 commit。之后从该 clean detached commit 在新隔离根生成 dry-run；旧 `T3bJ` 报告只作历史 provenance。dry-run PASS 后才在无其他 benchmark/FUSE/RAID 负载时显式 `--execute --scales 1000,10000,100000 --rounds 3`，保存原始报告、环境、SHA 和进程清理结果。

- 2026-11-23 16 个旧 FPGA/QZ 工件已迁移且原路径 symlink 可用；迁移根 `/srv/compactfs-xfs/disk1/data1-relocate-20261123j.OcyNDj` 是当前数据所有者，不得删除。先完成独立 evidence review 和 `/data1` 新候选只读审计；若再迁移，必须整组复制、保留硬链接、原子发布、删除前后全量 SHA/元数据复核并用 df 增量结算。随后串行处理 old-singlewriter harness review、真实旧/新对比、Data pprof 和全仓门禁。详见[迁移记录](../../docs/data1-relocation-20261123j.md)。

- 2026-11-23 clean `f97823c` cap1m 已 PASS 并资格化（51 checks、1M 文件、0 目录、c=32 seed/lookup/stat 与 c=1 list）。benchmark 已停止，当前无该证据根进程/端口。下一步严格串行：先审查并 cherry-pick 数据 PUT inventory 候选 `10fbaa0`，重跑 `./fs/cluster/data`、目标 race、placement/backup 和 vet；再审查 old-singlewriter harness 五提交并做 dry-run/真实对比；随后用 `--cpu-trigger first-data-write` 运行真实 Data pprof，最后执行全仓 test/vet/build、race 和兼容 smoke。任何新代码变化后不得沿用 cap1m 原始身份；性能前后对比必须使用同一数据集和真实命令/SHA。
- 2026-11-23 Data PUT inventory 已合入 `5a604c4` 并有真实 smoke A/B，但端到端结果中性（-1.94%～+0.88%），不能声称吞吐提升。下一步审查并 cherry-pick old-singlewriter harness 五提交，先在无其他重负载时做 dry-run 校验来源/命令/哈希，再用新隔离报告目录显式 `--execute` 运行旧版单 Writer 与 distributed c=1 的配对矩阵；不得把 distributed c=1 或当前 cap1m 冒充旧版单 Writer。随后进行真实 Data pprof、最终全仓门禁和兼容 smoke。证据见[A/B 记录](../../docs/multiwriter-data-put-inventory-ab.md)与[精简 JSON](../../docs/multiwriter-data-put-inventory-ab.json)。

- 2026-11-23 `/data1` 顶层散落测试工件已完成可恢复清理，264 文件/3,767,923 B，df used 减少 6,316,032 B、inode -264；继续仅在明确未引用/未打开且属于测试工件时清理小文件，不把 54 个引用项或用户/AI/FPGA 主体纳入自动 SAFE。后续 benchmark/profile/证据继续写 disk1–disk4，不回 `/data1`。证据见[清理记录](../../docs/data1-loose-cleanup-20261123i.md)与[精简 JSON](../../docs/data1-loose-cleanup-20261123i-summary.json)。

- 2026-11-23 旧单 Writer/当前分布式 c=1 对比 harness 已提交准备，但真实运行必须等 `cap1m`/disk4 和任何 benchmark/FUSE/RAID/多进程负载完全安静。先在隔离 detached 的 `f761ef6` 与当前 committed tree 上完成 dry-run，确认来源/首分布式后代/clean tree/harness SHA 和 `/srv/compactfs-xfs/disk1` 报告同文件系统；再显式 `--execute --scales 1000,10000,100000 --rounds 3`，逐轮记录命令、CPU/GC/RSS、P50/P95/P99、IOPS/MiB/s、Data backend usage 和正确性。1M 只能在资源检查与时间预算允许时单独追加，不能把 c=1 称作旧单 Writer。详见[对比说明](../../docs/old-singlewriter-comparison.md)。

- 2026-11-23 cap1m（`bd163ca`）与 RAID/EC 八布局多进程并发矩阵（`766eae3` 产品 + clean harness `38ea61f`）均已完成并资格化。阵列矩阵覆盖不同对象并发、同 key/同 partial-final-stripe 几何 fail closed、丢成员/Repair 中写、repair/delete 不复活、chunk 去重与 SIGKILL marker、EC FUSE 操作重叠；详见[证据](../../docs/multiwriter-arrays-concurrency-766eae3.md)。共享 partial stripe 原位更新明确 unsupported，物理盘/掉电、旧 Writer/Afero、S3 和在线 TTL takeover 仍未闭合。下一项用最新 HEAD 的 `benchmark-multiwriter.py --profile smoke --pprof` 采集 CPU/heap/goroutine，并针对数据 PUT 的两次 inventory bbolt fsync、descriptor/object 双 fsync、Meta JSON/base64 编解码和 Raft read-barrier/gate 做逐项优化。每项必须以相同 smoke 数据集和最新 HEAD 的 cap1m/目标回归证明前后差异，不能把 pprof 采样 run 当性能资格。

- 2026-11-23 pprof v2 触发机制已实现但尚未真实运行：在 cap1m 和 disk4 重载结束后，从新 commit 的 clean detached worktree 构建产品，用 `profile-multiwriter.py --cpu-trigger first-data-write --profile smoke` 验证 marker/`cpu_schedule`、Data CPU 样本和进程收尾。先用 manifest 核对 CPU UTC 与 `seed-smoke-data` 实际窗口，不能仅凭触发状态声称完整覆盖；如果20秒仍只覆盖短 stage，再以证据决定固定分钟式更长上限或更精确的结束跟随，不能在主 tree 猜测修改。该 run 只作诊断，不是性能资格。

- 2026-11-23 `/data1` 第八轮清理已释放 9,074,425,856 B 并减少 7,421,777 inode，但归档仍占 disk4，受保护用户/AI/FPGA 数据仍在；继续使用 `/srv/compactfs-xfs/disk1`–`disk4` 的隔离工作根，不把新 benchmark、profile 或证据默认写回 `/data1`。
- 2026-11-23 clean `f97823c` 的首个 smoke pprof 已完成并分析，但 CPU 窗口在 `seed-smoke-data` 前结束，Data 只有6样本/0.06 s；heap/allocs 是 readiness 快照，mutex/block 为0样本。下一轮诊断必须在 Data 数据阶段内开始采样，并明确决定是否配置 mutex/block runtime rate；之后才可从 Meta JSON/Raft/Authority/RPC/GC 与 Data bbolt fsync 可见性中筛选一项候选，以同数据集和独立回归做前后对比。当前没有 Data 热点归因、优化采用或性能资格。证据见[诊断边界](../../docs/multiwriter-pprof-diagnostic-f97823c.md)与[精简 JSON](../../docs/multiwriter-pprof-diagnostic-f97823c-summary.json)。

- 2026-11-23 `/data1` 第七轮只读审计确认自动 SAFE 为 0；不要执行大规模删除。若需要继续腾空间，只能由用户明确扩大 FPGA/证据边界后，按 FIO 整目录、qz01 成对 `.gen/.runs`、Racp62 的顺序逐批归档、SHA/硬链接校验、按 df 增量结算；AI/模型、datanext2、tiered-vgpu、media-gateway、xfstests、cpfs-xfs 不动。该轮看到的 139 个缺失 worktree 注册已随后在保存 dry-run/admin 证据后 prune，复跑 dry-run 为 0；该操作只回收根盘约 18.9 MB，对 `/data1` 无收益。详见[第七轮审计](../../docs/data1-audit-20261123f.md)与[prune 记录](../../docs/data1-worktree-prune-20261123h.md)。

- 2026-11-23 `eed2ad4` 已提供默认关闭的 loopback-only Meta/Data pprof；cap1m 完成后先用最新源码启动真实三 Meta/RF3 Data，并显式打开 `--pprof-listen 127.0.0.1:0` 采集 CPU/heap/mutex/block。`c353067` 的 benchmark `--pprof` 可给自有三 Meta/三 Data 自动分配回环端口并打印。新增 `scripts/profile-multiwriter.py` 默认包装 `--profile smoke --pprof`，从 aggregate stderr 取 leader/端口并在 `cluster ready` 后收集六类有限 profile；其 16 项静态测试不启动集群。cap1m 结束且无回环负载后，先用该 wrapper 从干净 committed worktree 验证证据、空/失败路径和进程收尾；采样运行只能作诊断、不能写入验收性能。再针对 weighted Authority/`weightedTransact` gate、WAL/bolt、Foreign RF3 PUT 与 metadata apply 做一项一提交的优化，并给出同数据集前后对比。

- 2026-11-23 `/data1` 第六轮 51 叶归档清理已完成，实际 df 净释放 40.374 GB、inode -5,188；不要改写为 49.118 GB 物理回收，G2 的 8.744 GB 差额仍未归因。当前正式 `cap1m` 在 `/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-bd163ca-KjgFWOzzWA` 运行，不得并发启动第二 benchmark；完成后单独资格化。后续 `NEEDS-REVIEW` 的 `.gen/.runs`、FIO 1.86 GB、`cpfs-multiwriter-Racp62` 1.13 GB 仍需逐叶审计，不可直接删除。详见[清理记录](../../docs/data1-cleanup-20261123e.md)。

- 2026-11-23 Meta readiness 修复验证完成后，继续从该干净提交运行独立 `cap1m`，再做数据写路径 pprof 前后对比；不要用旧 `2f211af`/`34ff102` 数字回填 current HEAD。

- 2026-11-23 `/data1` 第五轮清理已用可恢复移动完成，不是物理删除：8 个旧 CompactFS cache/backend 叶目录、14,088 文件和 42,567,997,235 逻辑字节已移到 disk4 `data1-cleanup-20261123d-1795382577`，逐文件 SHA-256 与源一致；`/data1` used 减少 42,342,727,680 B、available 增至 1,468,485,111,808 B。占用主体仍是活动 `datanext2` 1.203 TB 与 `tiered-vgpu` 837.8 GB，不能清；其余约 100 GB FPGA/测试目录因源码、bitstream、报告、凭据或硬链接保持 review。恢复与边界见[清理记录](../../docs/data1-cleanup-20261123d.md)。

- 2026-11-23 Native checkpoint 块层故障注入已在干净 `6c64cc1` 完成 `fsync-error` 3/3 与 `drop-writes-crash-reset` 3/3，六份报告均 `success=true`、`cleanup_safe=true`、空 errors；同一测试 ELF、boot ID、kernel 与 Go 环境，loop/mount/dm/mapper 终态均为 0。下一串行门槛是独立 current-HEAD `cap1m`、全仓 test/vet/race/build 和数据写路径 pprof；后续只在该 Native 写路径、同步边界、runner 或验证环境变化时重跑。此证据不证明物理掉电、kernel crash、torn write、控制器缓存重排、真实重启或 Raft Authority/WAL。详见[六次报告](../../docs/native-block-fsync-fault-validation-20261123.md)与[精简 JSON](../../docs/native-block-fsync-fault-validation-20261123-summary.json)。

- 2026-11-23 QEMU VM 硬复位已由干净 `ea1a7c6` 真实 PASS：3/3 轮、`success=true`、`failures=[]`、`cleanup.safe=true`、65.132 s，每轮确认 Native+Local 写后精确复核并 `SIGKILL` QEMU，再以同一 overlay 冷启动并由产品/helper 完成正文、元数据、rename 和二次重开校验。Native 块层门槛已由 `6c64cc1` 完成；剩余串行门槛为独立 current-HEAD `cap1m`、全仓 test/vet/race/build 和数据写路径 pprof。只有 VM 写路径、同步边界、卷格式或 helper 校验再次变化时才重跑 VM 三轮。该 PASS 不证明物理市电/宿主重启、torn write、控制器缓存重排、Raft Authority/WAL 崩溃恢复或跨机。证据见[VM 三轮报告](../../docs/vm-hardreset-ea1a7c6.md)与[精简 JSON](../../docs/vm-hardreset-ea1a7c6-summary.json)。

- 2026-11-23 真实 NBD 已在干净 `46781d8` PASS；该序列中的 QEMU 三轮硬复位随后已由 `ea1a7c6` PASS，Native `fsync-error`/`drop-writes-crash-reset` 各三次已由 `6c64cc1` PASS。剩余门槛为独立 current-HEAD `cap1m`、全仓 test/vet/race/build 和 pprof。NBD 只证明单主机 Local 块导出，仍缺多主机共享块盘 fencing。

- 2026-11-23 九种阵列布局已在干净 `d23299d` 功能/恢复 PASS；该序列中的真实 `/dev/nbdN`、QEMU 三轮和 Native 块层故障各三次已分别由 `46781d8`、`ea1a7c6`、`6c64cc1` 完成，剩余为独立 current-HEAD `cap1m`、全仓 test/vet/race/build 与数据写路径 pprof。阵列并发 Writer 和 partial-stripe 压力仍是独立缺口，不能用本轮目录成员恢复外推。

- 2026-11-23 gateway raw/gzip/zstd 已在干净 `d23299d` 三次 PASS；该序列中的 arrays/RAID/EC、真实 `/dev/nbdN`、QEMU 三轮和 Native 块层两场景均已分别由 `d23299d`、`46781d8`、`ea1a7c6`、`6c64cc1` PASS，剩余为当前 HEAD `cap1m`、全仓 test/vet/race/build，最后对数据写路径做 pprof 前后对比。每项先确认无其他串行设备/FUSE/回环负载。

- 2026-11-23 weighted local-only 已在干净 `98a6f1c` 连续三轮 PASS，open-handle、全断网恢复、SIGKILL leader、重启、authority-only 丢失和 RF3 repair 已闭合。原串行序列中的 gateway、九种 arrays/RAID/EC、NBD、QEMU 和 Native 块层两种场景已分别有 `d23299d`、`d23299d`、`46781d8`、`ea1a7c6`、`6c64cc1` 证据；剩余为独立 current-HEAD `cap1m`、全仓 test/vet/build，再用 pprof 优化约 58–72 ops/s 的数据写提交路径并提供同数据集前后对比。

- 2026-11-23 下一步在正式 evidence benchmark 结束且无其他回环负载后，运行 `verify-weighted-cluster.py --local-only` 以真实触发新 open-handle rename/unlink trace；校验 `report.open_handle_rename_unlink`、holder PID 清理和无 mount/进程残留后，再把结果写回矩阵第10项。静态 harness 不得替代该运行。

- 2026-11-23 当前正在运行正式 evidence benchmark（PID `1362156`，工作目录 `/srv/compactfs-xfs/disk4/cpfs-mw-evidence-current-Uqw8VdAu`）。其产品源码选择点 `34ff102` 与 `HEAD` 之间排除 `.agents/`、`codemap/`、`docs/`、`scripts/` 后产品代码差异为空。先等待正常 stage 结束并取得 report/summary/run.log、source/binary SHA、`actual_matrix/not_run/skips` 和 cleanup 终态，再单独作资格报告；`evidence` 不含 1M cell，1M 必须由独立 cap1m 证明。不并发启动 QEMU/NBD/RAID/FUSE 或回环故障重负载。`/data1` 第三轮安全清理已完成，461 个目录/10,336,534,528 bytes、零错误，归档 SHA 已复核；归档 provenance 缺口见 ISSUES。

- 2026-11-23 VM 硬复位 runner 已由干净 `ea1a7c6` 完成真实三轮 PASS：3/3 轮、`success=true`、`failures=[]`、`cleanup.safe=true`、`owned_qemu_after=[]`，六个 QEMU 代次确认停止，临时 key 与自有 run root 删除。每轮 boot ID 改变，machine ID、非 root UID、guest `virtio-cpfs-21c430cd3f-rNN` serial 与同 overlay dev/inode 保留；产品 format、完整 payload SHA、inode/size/mode/kind、rename、旧名消失及二次重开均通过。后续只在该验证涉及的写路径、同步边界、卷格式或 helper 校验变化时重跑；不得启动/修改 `alma9-250`，不得用 dm-flakey/drop_writes/ACPI shutdown 替代；guest VM 硬复位不等于物理盘或控制器缓存掉电。

- 2026-11-23 历史 NBD 计划已由干净 `46781d8` 的真实 `/dev/nbd0` PASS 完成：四独立进程写 64 MiB、fsync/syncfs/FLUSH/fstrim、只读冷重挂、`e2fsck -fn`、完整 SHA 和 cleanup 终态均有原始证据。该历史报告不自动证明 current HEAD；若最终回归要求当前提交或 NBD/块导出写路径、同步边界、runner 变化，需从干净提交重跑；不得外推多主机共享块盘 fencing、物理掉电/控制器缓存或吞吐。

- 2026-11-23 正式 evidence、local-only、RAID/EC 和 NBD 都结束后，从干净提交构建并分别运行 `verify-gateway-cluster.py --codec raw`、`--codec gzip --compressible`、`--codec zstd --compressible`，每次保存原始 report、binary/source/runner SHA、payload hash 和三份 Data payload 统计。只有双挂载完整读回、重复写不增物理字节、删除首引用后幸存文件可读且压缩边界断言通过才可回填第13项；不得把先前 dirty-source DataVolume 报告或只用 Go 单元测试外推为 current-HEAD 实测。

- 2026-11-23 两物理主机 Multi-Writer 已 PASS（`34ff102`，单次功能运行）：双 host/boot、同 inode 两窗口、两 host append、远端 revoke、leader SIGKILL/FenceAll、恢复四路读回和19进程清理均有外部 report。下一步从干净 current HEAD 运行正式 evidence/性能矩阵；除非代码变化或正式故障矩阵要求，不再以“尚未执行”重复两机功能门槛。不得追加受控任意网络分区、跨机 direct、物理掉电或吞吐结论。

- 2026-11-23 `2f211af` 新版 cap1m 已完成并单独资格化：1M 普通文件/0 目录、c=32 lookup/stat 与 c=1 list 各1M零错误、全局 inode sidecar 严格唯一；原始证据位于 `/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC`，Git 只收录[Markdown](../../docs/multiwriter-cap1m-2f211af-qualification.md)与[精简 JSON](../../docs/multiwriter-cap1m-2f211af-qualification.json)。下一步从干净 current HEAD 构建运行 formal evidence；不得将该 run 的吞吐或 namespace cap 回填为 `133eefe`/`ae2048e`/`73a79c1`/`07a2a72`/当前 HEAD 结果。

- 2026-11-23 两机 PASS 的 append 人类可读 check 文案写 “16 non-overlapping offsets”，但机器可读 receipts 只有 8 个 4 KiB 范围，总字节32 KiB；后续若修 runner 文案须作为独立代码提交并重跑，不得在当前文档中把8改成16。

- 2026-11-23 新 harness 已增加每 stage host-interface 网络计数并保持 Python 22 项测试通过；正式 evidence 将从该提交后的干净 worktree 构建，报告只把网络字段解释为共享主机/lo 计数。已完成的 `2f211af` cap1m 和旧 bd7d4b6 evidence 均无该字段，不能回填。

- 2026-11-23 Writer Lease ratchet 已完成并提交 `133eefe`：同一 leader Manager 使用不可回退的 `max(previousEffective, wall, anchorWall+monotonicElapsed)`；真实单节点 Authority+Raft 回归覆盖向前/向后墙钟步、suspend、monotonic 到期、Renew epoch 和并发读取，replica external commit 覆盖过期 admission。该步发生时 cap1m 正在 disk4 运行，因此只运行了目标普通/race/vet，未启动三进程或正式负载。下一步可在独立窗口用受控 OS/VM 改钟验证真实 NTP step、suspend/resume 与 Manager 重开后的绝对期限边界；若要求跨重启严格 TTL，需要先设计可版本化的持久时钟锚点，不能沿用当前“磁盘格式不变”的前提。

- 历史计划阶段（已由顶部 `6c64cc1` 六次 PASS 覆盖）：2026-11-23 Native 块层故障 harness 由 `7671891` 提交；当时计划在独立窗口对两种场景各至少复跑 3 次、核对报告/ELF/harness SHA 和清理终态，再回填文档。最终运行完成了 `fsync-error` 3/3 与 `drop-writes-crash-reset` 3/3，Python 无设备测试 10/10；证据与边界见[六次报告](../../docs/native-block-fsync-fault-validation-20261123.md)。`drop_writes` 只证明成功返回的 payload 未持久，不能证明 fsync 失败、目录项删除、物理掉电或 torn write；本次也没有据此声称全仓 test/vet/build 已通过。

- 2026-11-23 `dca050b` 独立 cap1m 已完成：1,000,000 普通文件、0 benchmark 目录、1M entries，lookup/stat c=32 与 list c=1 均各1M操作零错误；原始 report/summary/manifest 与 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/dca050b-cap1m-20261123/` 哈希一致。该旧客户端不检查 inode 身份或全副作用，报告中 `list_exact_identity_and_uniqueness` 只能按名称/索引完整性解释；见 `docs/multiwriter-cap1m-dca050b-qualification.md` 与 JSON。新 `2f211af` cap1m 已补 sidecar 证据，下一步在无其他本 runner workload 的窗口从干净 current HEAD 运行 formal evidence；不得把任一 cap1m 与 evidence 矩阵合并。


- 2026-11-22 真实 CLI 活跃 owner 负控已完成并待提交；旧 Writer 覆盖负控也已通过。下一步优先接通活动 placement Store hot swap 或补真实掉电/torn write 的可用证据；旧 `bd7d4b6` evidence 已失败并单独资格审查，新 harness 的正式 evidence 仍待从干净提交运行。


- 2026-11-22 旧 Writer 覆盖负控已实际通过并待提交；下一步补真实 `cpfs array lock inspect/remove` 与暂停/已崩溃 owner 的 CLI 子进程负控（含替换 marker 保留），再把结论写入 ISSUES。旧 `bd7d4b6` evidence 已失败，不能与当前脚本语义混写；新 harness 的正式 evidence 尚待运行和审查。


- 2026-11-22 Afero 跨进程负控与 Array fail-closed 已完成并待提交；下一步按矩阵实现固定 `94f72f7` 的旧 Writer 覆盖负控（opt-in、隔离 worktree 构建、helper 不得用 mock），以及真实 CLI `array lock inspect/remove` 在活跃 writer 下的负控。正式 evidence 报告一经完成仍须单独 qualification。


- 2026-11-22 WAL compaction 真实 `SIGKILL` 两窗口（事务 callback 内、事务已提交但内存 marker 未发布）已由 Linux 子进程测试覆盖并提交；`Open` 后 `Applied=S`/`Ready=false`、未 Start 时 `CompactWAL` 返回 `ErrNotReady` 且零改盘也已断言。下一项按优先级继续补真实掉电/torn write/目录 fsync 失败证据，或处理 Afero 旧 Writer 跨进程负控矩阵与正式 evidence 报告审查；自动 WAL compaction 仍保持关闭。


- 2026-11-22 Array crash 遗留锁与 S3 条件能力已完成本地闭环：`array lock inspect/remove` 在停写前提和已有 metadata/阵列身份下诊断/条件清理 32-byte marker；`array lock probe --yes` 显式验证 `If-None-Match:*` 排他、错误 ETag 条件删除被拒且保真、正确 ETag 条件清理无残留，Local 签名服务和忽略任一条件的负控均通过。下一步必须在真实云/兼容 S3 bucket 执行 probe 并保存输出，再补旧二进制/Afero 混跑矩阵、活动 Store hot swap、WAL crash 窗口和百万级正式报告。不得把该离线清理或 loopback probe 宣称在线 takeover、真实云验收、TTL 自动接管或活动旧 writer fencing。

- 2026-11-22 基准 runner 报告语义已改为 observed-only 并机器标注未采集域；正式 evidence 仍由旧 bd7d4b6 harness 生成，必须原样保留 report/summary/manifest 与 SHA，用单独 qualification 解释旧 `scaling_vs_c1` 字段、list page latency、RF3 seed-only 和未跑单元。不得把当前脚本修复回填到旧 report，也不得在正式结果外推纯并发加速或旧版单 Writer 对比。

- 2026-11-22 当前状态：真实三 Meta + 三 Data 的运行中 InstallSnapshot 已有两类 opt-in 子进程证据：SIGKILL 落后 follower 后重启触发安装，以及保持进程存活但阻断其自有 TCP relay 后恢复触发安装；后者继续用旧 leader `SIGSTOP`/replacement commit/SIGCONT 覆盖新 term 追赶与最终选主读回。下一步是等待并审查正式 evidence 基准，不重启同负载；之后补跨物理机、非 relay 任意分区、真实掉电/torn write 和 Authority 生产 admin WAL compaction crash 窗口。单 relay 不能证明 leader 已有 outbound heartbeat 被隔离；手动 compaction core 的 before/after commit `SIGKILL` 已另有覆盖。

- 2026-11-22 多 Writer：先在干净 detached worktree 使用已提交 harness 重跑 `smoke`，再运行 `--profile evidence`（1M 仅作为真实32进程 Create setup 后的 lookup/stat/list c=32；100k data 仅 random read c=32），从当前版本重新取 c=1/c>1、CPU/RSS/GC、backend 字节和放大证据，生成 docs 报告。不得复用 smoke 或旧版本数字。

- 2026-11-22 当前状态：`Authority.CompactRaftWAL` 已通过默认关闭、admin-only `authority.raft.compact-wal` 和 `cpfs server raft compact-wal` 显式暴露；Meta 用 `--allow-raft-wal-compaction` 或 `[meta.raft] allow_wal_compaction=true` 开启，关闭时方法 not-found 且零调用。请求严格空 `{}`，Authority 的 active verified snapshot 仍是唯一 cut，原 leader/read-barrier/domain-watermark/proof/WAL 门禁不变；启动、恢复和 snapshot 创建不自动调用。手动 compaction core 的 before/after commit 真实子进程 `SIGKILL` 已覆盖；仍缺 Authority namespace/snapshot 块层四格与生产 admin compaction crash、物理掉电/torn write、目录 fsync 故障和跨物理机验证。保持默认关闭，不把 freelist 页回收写成物理文件缩小。

- 2026-11-22 历史下一步（已由顶部当前状态取代）：跨 NodeID pending startup、Authority destination base 重写、placement source/local identity、最终 candidate 复核与 journal v2 已接线；运行中 follower transport 与同 PID fresh reopen 已随后完成真实 3 Meta 子进程验证。剩余活动 Store hot swap、真实掉电/torn write 和自动 WAL compaction 仍关闭。

- 2026-11-22 更新：`utils/raft` 已有 manual-only `Node.CompactWAL(ctx)`，`fs/cluster/authority` 的 `CompactRaftWAL(ctx)` 已由默认关闭、admin-only `authority.raft.compact-wal`/`cpfs server raft compact-wal` 显式暴露；它要求 active leader、fresh ReadBarrier、逐域 native watermark 重验、进程内 verified proof，并在 compact 后复核 leader/term。生产 follower InstallSnapshot/placement source identity/native fresh restore 已有后续真实子进程证据；手动 compaction core 的 before/after commit `SIGKILL` 也已覆盖，但仍缺生产 admin compaction 的块层 crash、物理掉电/torn write 和目录 fsync 失败证据。保持自动压缩关闭，且不得把 freelist 页回收表述为文件缩小。

- 2026-11-22 更新：真实 `1 Meta + 3 Data` 产品子进程回归已用 `CPFS_META_RESTART_BINARY` 跑通本机 Self NodeID base install：admin snapshot 后 SIGKILL Meta、只删 `authority.db`、保留 Raft snapshot/WAL、同 NodeID/端口重启，baseline/tail/probe、空 backup `Last=0` 与干净关闭均通过。下一步仍是跨 NodeID provenance、独立进程 follower InstallSnapshot/追赶、真实掉电/torn write 和自动 WAL compaction；不得把本机重启证据外推为这些能力。

- 2026-11-22 更新：placement 已有活动 root Store 本机替换 primitive `InstallActiveSnapshot`（真实 bbolt/HTTP、并发/失败/race 测试通过，未接入生产）。下一步在 `cmd/server` 可信 cut 后调用并保证重启/启动路径在 source-authored tail 前由 participant `Restore`（source!=local）或显式 pin 重建 local identity；同时完成可信 source identity、源 payload 与 rebase 后 local candidate Bytes/SHA 分离校验。远端 InstallSnapshot 与自动 WAL compaction 仍关闭。

- 2026-11-22 更新：本机 pending Authority base 已接入 `MetaServer.Run`，启动测试覆盖 journal 丢失、空 backup、fresh native 与 tail。下一步审查并行中的 placement 活动 Store fresh restore，补可信 placement source identity、源 payload SHA 与 rebase 后本地 candidate Bytes/SHA 的分离校验；接入独立进程 follower 的 Authority+native InstallSnapshot，并跑真实三进程追赶/分区/重启。全部完成后才考虑自动 WAL compaction；显式 admin compaction 已默认关闭接入。

- 2026-11-22 更新：本步已增加 admin `authority.snapshot.create` 与 `cpfs server snapshot create`，只创建本机持久检查点，不启用远端安装或 WAL 裁剪。阵列多 Writer 可变对象已增加真实 Local 验证的 per-object 条件锁，Repair/Delete 复活已修复；剩余是锁 crash 残留的离线清理流程、旧二进制/Afero 跨进程边界以及阵列级压力和百万级基准。本机 pending-cut 接线已由 `a8ee1e0`/`1951598` 完成；随后启动事务修复补齐 rollback 完成态/旧 journal 迁移、exact-cut 幂等、真实 writerlease validator 和 authority 路径嵌套拒绝。`utils/raft` bounded InstallSnapshot primitive 已由 `b927ef3` 提交，随后独立复核提交补齐 durable commit/发布窗口/restore 失败/有界读取证据。placement 跨路径双身份安装与 participant restore 已由 `57fdf48`/`b623496` 提供；下一步在生产从可信 provenance 传入 source identity、按最终 local candidate Bytes/SHA 校验并完成活动 Store fresh native 替换，之后才启用远端追赶；最后才启用自动 WAL compaction；显式 admin 入口已默认关闭存在。

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. 本机 snapshot 核心、Authority `CPFSAUS1` participant payload、writerlease 完整域镜像、pending cut 检查、Authority base 安装、namespace/placement fresh DB 安装、替换事务和 `MetaServer.Run` 启动顺序已完成；真实 1 Meta + 3 Data 产品子进程的 SIGKILL/Authority 删除/同 NodeID 重启也已通过。后续跨 NodeID provenance 和三 Meta follower InstallSnapshot 已有真实子进程证据；仍需补真实掉电与生产 admin compaction 的块层 crash。WAL 不会自动裁剪；显式 admin 操作仅默认关闭接入，其 core before/after commit `SIGKILL` 已覆盖，但生产块层 crash 尚未验收。
4. `utils/raft` 的有界 InstallSnapshot transport/core primitive 已完成并通过三节点 HTTP/TCP 与 race：空盘/落后 follower、generation 替换、损坏/超限/取消/丢失 ACK 重试、幂等、snapshot 非投票/非 Append ACK 及安装后提交。`b927ef3` 后的崩溃复核又覆盖 commit 不回退、envelope/bbolt 发布窗口、restore 失败重启、staging 丢弃后 offset 0 重启和精确有界内存读取。下一步只在生产启动接线具备 fresh native cut 后，把该 operation 接到真实 Meta follower 并按 RPC 消息上限启用；自动 WAL compaction/日志压缩仍需最后单独启用；显式 admin 入口已默认关闭接入。
5. Data PUT 鉴权过期后的有界自动重签已实现（403+`unauthenticated`，每副本一次、三路共享一次 `direct.renew_object`），并有 direct/proxy 真实 httptest 回归；下一步把过期注入放进三进程/跨 leader 场景，补上传期间 heartbeat，并推进跨 leader 物理 orphan GC；验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
6. 阵列八种布局的真实 Local 可变对象竞争、独立子进程锁竞争、Repair/Delete 复活回归，以及 crash 残留锁的显式离线 inspect/条件 remove 已完成，见 [验证](../../docs/array-multiwriter-lock-validation.md)。离线命令不会探测 owner 活性，也不 fence 仍在运行的旧 writer；下一步补真实云 S3 条件删除能力探测、旧二进制/Afero 混跑负控矩阵、旧格式迁移与百万级基准，不得把当前锁外推为 TTL 自动接管或完整跨节点物理 GC。
2026-11-25 rollout CLI 已接线但仍只执行 operator 提供的 lifecycle argv；下一步需在隔离环境用真实
Meta/Auth stop/fence/start/confirm 命令演练重启续做，并把 proof/argv/state 原始件纳入迁移 runbook。之后
再做真实三节点 Authority HashiCorp cutover；同机 helper/netns 不能替代跨物理机或掉电证据。
2026-11-25 下一步对 weighted 热点做 fresh disk4 current-only A/B（隔离目录、相同 workload/同步边界），只
比较源码变更前后的确认延迟/吞吐；不得把本次删除重复 `Status` 的静态推断写成性能 PASS。HashiCorp
post-proposal 完整性读取和 group commit 仍不改，后者必须先有确认证明再评估。
2026-11-25 HashiCorp migration target 首次静态组 bootstrap 已实现并覆盖非空 cut/续写/半成品拒绝；下一步仍需接入 durable quiesce/read-only proof 和真实三目标迁移编排，不能把单目标启动测试当生产切换资格。
2026-11-25 Auth 本地 quiesce proof 已接 weighted/HashiCorp/paired migration admin；下一步需要真实三节点 Auth/Meta 同一 migration ID 的 stop/fence/target-before-write executor 演练，或补跨节点网络隔离后的旧 writer fence 证据。不得把 Auth 本地 mutex proof 当跨成员一致性。
2026-11-25 weighted post-proposal status 快路径已实现；下一步跑受影响包与全仓 gates，并以隔离 disk4 小 smoke 只核对无回归。正式 group commit 仍未实现，不能删 Sync 或副本确认。
2026-11-25 detached short-matrix 已明确逐操作确认成本；不要再无界重跑 10k。下一步若继续优化，必须设计可证明的 group commit/批量 durable barrier，保持每个已确认操作的持久语义、RF3 和旧 writer fencing，再用小隔离 A/B 验证。
2026-11-25 写准入 map clone 优化已完成；下一步仍应优先做有确认边界证明的批量 durable barrier，不能把本机分配减少写成吞吐 PASS。
2026-11-25 view admission map clone 优化只覆盖 barrier 前 Active 检查；最终 callback 仍需完整状态。下一步继续寻找可证明的 durable batching，保持每个确认操作的持久语义、RF3 和 fencing。
2026-11-25 target-member manifest 已完成身份材料层；下一步必须实现每节点 durable HashiCorp WAL/identity/bootstrap/snapshot materialization 与导入校验，再做真实三节点切换/回滚，不能仅复制 authority.db 或 manifest。
2026-11-25 target manifest 已接入 fresh-bootstrap 校验但仍只是可选身份材料；下一步仍需逐节点 durable WAL/identity/bootstrap/snapshot materialization 与导入校验，不能以 present manifest 放宽 2+ 成员门禁。
2026-11-25 target-state inventory 已提供 materialized state 的只读审计边界；下一步仍需真实 per-node WAL/snapshot import/materialization 与三节点 rollback，inventory 本身不能授权启动。
2026-11-25 下一步：使用真实停止的目标节点目录运行 `MaterializeHashiCorpTargetState`，逐节点调用
`InspectHashiCorpTargetState`/`ValidateHashiCorpTargetState` 并执行启动、选主、leader SIGKILL 与 rollback 演练；
当前 API 只复制既有 HashiCorp WAL/snapshot，不会从 weighted journal 生成共识历史，不能把本机临时目录测试升级为跨机或掉电资格。
2026-11-26 Stable-FD hardening is implemented in the Authority manifest/inventory
evidence path; after the full repository gates, keep the next step focused on
real target-member stop/fence/start/rollback rehearsal. Production Meta/Auth/native
coordination and cross-host/power evidence remain open.
2026-11-26 Authority target/inventory evidence 与 HashiCorp identity marker
的 stable-FD 绑定已完成；本步提交后下一步继续真实 target-member
stop/fence/start/rollback rehearsal。不要把本地路径安全修复外推为生产切换资格。
2026-11-26 Next: keep the post-start HashiCorp rollback inventory gap explicit; a future step must bind rollback proof to a post-run inventory without weakening accepted-writes/fencing checks. The current fix only covers no destination published.
2026-11-26 Next: run the real three-member target-state lifecycle through `MigrationRollout` commands so rollback proof v3 is produced by an operator-shaped process, then bind Meta/Auth/native drain evidence; same-host rehearsal still does not close cross-host/power or production-default cutover.
2026-11-26 当前 HEAD netns 证据已更新；下一步继续把 Meta/Auth `migration-fence` 接入真实 operator stop/fence/start/confirm/rollback，并产出三份绑定 evidence，再评估可获得的跨物理机或掉电资格。不得把本轮同宿主 netns 结果升级为生产切换。
2026-11-26 下一步先提交 rollout evidence envelope 这一独立修复：确认普通/race、全仓 test/vet/build 和文档一致后，再把 envelope 接到真实 Meta/Auth/native operator stop/fence/start/confirm/rollback。Meta/Auth source cut 与 canonical bundle 的进一步绑定、HashiCorp paused writer/FenceAll/ESTALE、跨物理机网络、掉电和生产默认 engine 仍是后续边界，不能由本次同宿主 helper 或 netns 证据代替。
2026-11-27 尾项快路径（含同 Update 尾项校验）后先完成全量 root/vet/build 与当前 HEAD 小 smoke；若做性能结论，必须重跑同数据/同步边界的独立 A/B，不能把 pprof 诊断或单包耗时当吞吐资格。HashiCorp 默认切换、WAL/native migration、operator fence、跨机/掉电和在线 RAID 仍优先未闭合。

2026-11-27 当前 smoke 已绑定 `ca6a5ea`；下一次性能判断仍需未采样、同矩阵、同同步边界的 A/B，不能用 12 个 pprof sample 或 smoke wall time 凑成正式收益。HashiCorp 默认切换与 native/WAL migration 继续优先。

2026-11-27 `1b296bf` 已重绑 smoke 与 Auth/Meta netns normal/race；pprof 仍只作当前热点诊断，正式 old/current、默认 HashiCorp 切换、native/WAL migration、operator fence、跨机/掉电和在线 RAID 仍 OPEN。
2026-11-27 response CommitTerm reuse 后先跑全量门禁与同 HEAD smoke；不要把局部重复读减少推成整体收益。当前真正成本仍是 RPC JSON/socket、bbolt Sync、Authority/FSM 与完整 rollout/native migration。
2026-11-27 同一 append 的 `PrevLogIndex == Commit` 重复 WAL lookup 已缩小；仅成功 lookup 复用，损坏回归通过后再跑全量门禁。继续把批量 replication WAL 读取视为较大风险项，不直接改。
2026-11-27 HashiCorp 参数预检已提交前验证；下一步仍需真实三节点 Authority engine/leader SIGKILL 后 migration executor 与 rollback 演练。不要把纯配置预检当作默认 engine 切换或跨机证据。
2026-11-27 replication range read 后需完成全量门禁和同 HEAD smoke；若观察到收益也只能绑定同矩阵诊断，不能替代 old/current 正式 A/B。批量读事务已优化，下一优先仍是 HashiCorp migration/native WAL 与多数派 netns。
2026-11-27 weighted netns gate 已有真实 normal 通过；若跑 race 必须显式使用 CGO=1 race product binary/harness，不能把纯 Go product + race harness 写成 race 产品证据。HashiCorp production switch/native migration/operator fence 仍优先。
2026-11-27 当前 HEAD HashiCorp Meta/Auth netns normal 已重绑；下一步仍是 production HashiCorp engine identity/open/snapshot/member wiring 与 native/WAL migration executor/rollback，不能把 same-host gate 当生产切换。
2026-11-27 target rehearsal 已绑定当前 HEAD；下一步仍需真正 weighted→HashiCorp WAL/native conversion 或明确保持 2+ 成员 migration fail-closed，并把 external Meta/Auth drain/fence 接入 operator-shaped rollout。不能把 copy-only rehearsal 当生产切换。
下一步优先审查 HashiCorp target rollout 的 operator drain/fence/start/confirm/rollback 与 native/WAL 转换边界；startup poison 仅关闭本进程失败重试，不能把 copy-only rehearsal 升格为生产切换。继续保持跨物理机、掉电、正式 old/current 性能、在线 RAID/EC 和全局 dirty owner 门禁为 OPEN。
2026-11-27 先完成 create durable generation 这一个独立性能修复的 affected/race/full/vet/build，再在 disk4 真实小写 workload 做 before/current 对比；若收益不稳定只保留正确性修复，不把局部代际复用写成整体提速。其余真正 group commit、HashiCorp 默认切换、migration/rollout、跨机/掉电和在线 RAID/EC 仍 OPEN。
2026-11-28 applyCommitted raw range prefetch 已完成代码与顺序回归，下一步跑 utils/raft race、root full/vet/pure build 后独立提交；随后用当前 HEAD 做受限 A/B/profile，不能把一次 bbolt View 省读事务写成正式吞吐资格。HashiCorp 默认 engine、native/WAL migration/rollback、跨物理机、掉电与在线 RAID/EC 仍 OPEN。
2026-11-28 destination-existing migration lock 修复后，下一步完成 authority normal/race、root full/vet/pure build 并独立提交；不要把 engine flock 解释为运行时 fencing。HashiCorp 默认切换、native/WAL operator rollout、跨机/掉电和在线 RAID/EC 仍 OPEN。
2026-11-28 `b9e5a74` 当前 netns gate 已重绑通过；下一步继续 HashiCorp 默认 engine identity/open/snapshot/FSM/member production wiring、native/WAL migration 与 operator drain/fence/rollback，不把同宿主门禁当跨机/掉电资格。
2026-11-28 current target-state rehearsal 已通过；下一步仍需外部 operator stop/fence/native drain 与完整 rollout/rollback 证据，不能把 copy-only target materialize 写成 WAL migration 或默认 HashiCorp 切换。跨物理机、掉电和在线 RAID/EC 继续 OPEN。
2026-11-28 inventory parent-path guard implemented; next run authority normal/race, root full/vet/pure build and commit. Do not interpret this local path hardening as runtime fencing or completed HashiCorp rollout.
2026-11-28 先完成 rollout managed-path guard 的 full test/vet/pure build/race 和独立 commit；随后继续受限 Authority/Raft profile 与 HashiCorp offline migration/operator drain/fence 审查。不得把本机 path hardening 或同宿主 netns/target rehearsal 扩大为跨机、掉电或默认 engine 切换资格。
2026-11-28 完成 entry-hash benchmark fixture 修复后，继续用 disk4 隔离 profile；当前单节点诊断显示 weighted/HashiCorp Transact 约 357µs/op，HashiCorp View 约 91.6µs/op（VerifyLeader+ReadBarrier 线性化门禁，不能删除）。不把该诊断外推为网络/多节点性能资格。
2026-11-28 完成 server target-state map path guard 的 cmd/server normal/race、root full/vet/pure build 和独立 commit；随后继续 HashiCorp operator rollout/WAL-native conversion 的真实边界审查，不把本机输入保护当跨机或掉电资格。
2026-11-28 `b461404` netns evidence 已重新绑定并待 docs-only commit；下一步继续 production HashiCorp rollout 的 drain/fence、WAL/native migration 和 rollback 边界，不把同宿主门禁扩大为跨机/掉电资格。
2026-11-28 完成 process command identity guard 的 cluster normal/race、root full/vet/pure build 后独立提交；继续 production rollout 的真实 service drain/fence、WAL/native migration 与 rollback 边界。
2026-11-28 完成 HashiCorp source-transfer intent 对称绑定的 full cluster/root 门禁后，继续 operator stop/drain/fence、WAL/native migration 与 rollback 真实边界；不把本机 state binding 当生产切换资格。
2026-11-28 target-state rehearsal 已绑定 `48a04af`；下一步继续真实 operator drain/fence、WAL/native migration executor 与 rollback 失败恢复边界，保留同宿主/跨机证据分界。
2026-11-28 runtime preflight 已提交前完成验证；下一步仍需定义版本化 per-member PeerNodeID mapping/manifest 兼容契约，再实现离线多成员 WAL/native executor 与回滚。preflight 只提前 fail closed，不能宣称生产切换完成。
2026-11-28 ViewBarrier 状态读取优化待提交前门禁已通过；继续审查 Authority/Raft durable 串行热点，但不牺牲 quorum/Sync/Apply，也不把局部结果写成正式吞吐资格。
2026-11-28 Authority netns 旧 leader 失活/拒写断言已加入，待真实 netns normal/race 运行后绑定 commit；继续保持跨物理机、掉电和 shared-block fencing 为 OPEN。
2026-11-28 Authority-only netns evidence 已绑定 `c7abb36`；weighted/HashiCorp Meta product gate 与跨物理机/掉电仍需分别验证，不能由本轮 Authority-only 结果替代。
2026-11-28 no-majority netns 负控已消除单次 transport error 假通过；同宿主范围仍已绑定，继续处理跨机/掉电外部阻塞。
2026-11-28 Authority-only netns 文档已绑定 `5552c18`；weighted/HashiCorp Meta product gate 与跨机/掉电仍需分别验证，不由本证据覆盖。
2026-11-28 下一步门禁包含 RaftStatus poison snapshot 局部优化；它不解决 Authority durable 串行热点或正式 old/current 性能差距。
2026-11-28 HashiCorp Meta product netns 证据已绑定 `05914a4`；weighted product gate、跨物理机/掉电、WAL/native executor 与默认 engine 仍分别 OPEN。
2026-11-28 weighted product netns 证据已绑定 `43d8d3b`；跨物理机/掉电、正式旧新性能、HashiCorp 默认切换与 WAL/native executor 仍 OPEN。
2026-11-28 Stabilize the eventual snapshot ACK-loss regression before further Authority work; do not treat the old full-suite `commit=0` timing failure as a protocol result. After this independent commit, continue HashiCorp default-switch/WAL conversion and formal old/current qualification blockers.
2026-11-28 PostCommit proof status-read optimization is the next independent gate; after it passes, continue the HashiCorp PeerNodeID versioned contract and offline WAL/native executor. Do not count the local lock-read reduction as closing the 24.5x end-to-end gap.
2026-11-28 Next: implement offline weighted→HashiCorp multi-member WAL/native executor and rollback against the now-bound target identity; do not treat manifest-driven PeerNodeID assembly as a production cutover or cross-host/power proof.
2026-11-28 apply status copy optimization is implemented and awaiting full root gates/commit; continue HashiCorp multi-member native snapshot/WAL executor only with image digest, target-quorum semantics, and per-member rollback proof. Do not treat the local allocation benchmark as formal performance qualification.
2026-11-28 Fresh HashiCorp snapshot primitive is committed next only after full gates; wire it into migration only with CPFSAIM1 image digest, source weighted membership/quorum proof, durable per-member phase and rollback tests. Keep multi-member non-empty-history fail-closed until then.
2026-11-28 Fresh snapshot primitive now has a three-member loopback restore/election/propose regression; after this test-only follow-up gate, wire it into migration only with CPFSAIM1 image digest, source weighted membership/quorum proof, durable per-member phase and rollback tests. Keep multi-member non-empty-history fail-closed until then.
2026-11-28 Current Auth veth/netns gates are rebound to `800a2e1`; continue the source-bound fresh snapshot/multi-member migration executor and operator drain/fence, without treating this same-host evidence as cross-host or power-loss qualification.

2026-11-28 migration image cut binding is implemented as a read-only v1
preflight. The next migration work must still prove source image SHA/transfer
intent and weighted membership/quorum equivalence before any executor wiring;
do not copy weighted WAL or claim HashiCorp production conversion.

2026-11-28 old/current qualification is now closed for detached `6a04b6c` at the declared 3×(1k/10k) scope. Later source changes require a new explicitly bound run; do not reuse its numbers as current-HEAD or cross-host evidence.

2026-11-28 direct snapshot proof is implemented and awaiting root gates plus a fresh disk4 A/B. Do not reuse the detached old/current qualification to claim this optimization; compare an exact baseline and candidate while retaining all Sync/quorum/RF3 boundaries.

2026-11-28 direct snapshot proof has only one direction-check pair; if performance qualification is required, repeat an exact multi-round disk4 A/B after the tree is otherwise quiet. Keep the formal old/current report bound to `6a04b6c` separate.
2026-11-29 source membership evidence sidecar 已有只读 inspector 与 canonical validator；后续仍需把 evidence 在真实 InstallMigrationFence 采集/绑定、逐成员 Authority/native bundle、operator drain/fence 和启动后 readback 接入，不能把 sidecar/hash 当 fresh quorum 或 WAL 转换证明。
2026-11-29 seed 三成员同宿主启动/readback/failover 已有真实回归；下一步仍需 source membership runtime 原子采集、operator drain/fence、逐成员 Authority/native bundle 与跨物理机网络隔离，不得把该测试当跨机或掉电资格。
2026-11-29 source membership capture 已能在 fresh ViewBarrier 后取得 runtime 成员/hash；仍需把 capture+fence 在完整 operator quiesce/rollout 中可靠编排，并闭合逐成员 bundle、跨机和掉电证据。
2026-11-29 当前 netns 多数派/读准入门禁已绑定 `0bc996bf`；后续仍需真实跨物理机隔离、operator drain/fence、逐成员 native/WAL bundle 与物理掉电，不能把本机 veth 结果外推。
2026-11-29 seed 已消费 membership evidence；后续需把 SourceMembershipPath 接入实际 MigrationRollout/CLI 编排并完成 source fence 后逐成员 bundle/readback，不能把离线 gate 当 production cutover。
2026-11-29 下一独立步：把 rollout gate 绑定到真实 weighted source sidecar + durable fence 的 CLI 执行回归，并验证缺失/篡改不会触发 Stop；随后继续 HashiCorp seed 三成员启动/readback。性能 20.5397× 差距另行处理。

2026-11-29 下一独立步：为 `migration-authority-seed` 做真实 CLI 执行回归（weighted source sidecar、三成员 fresh state、Node.Start readback、失败 quarantine），再接 MigrationRollout 的 source membership fail-closed gate；不把 CLI 接线当 WAL/native conversion 或跨机资格。
2026-11-29 下一步：在真实 source-fence 后继续逐成员 Authority/native bundle 与 Node.Start readback；本步 rollout gate 只证明 sidecar 缺失/篡改不会在首次 Step 前触发 Stop/Fence，WAL/native conversion、operator drain/fence、跨机和掉电仍 OPEN。
2026-11-30 Next: add receipt-aware first `Node.Start` restore state machine only after a new initializing/completed inventory matrix; keep weighted WAL out of HashiCorp log, and retain quarantine/rollback on member failure.
2026-11-30 Next: first-start Node.Start restore still needs an explicit initializing/completed state matrix; CLI receipt input now reaches fresh seed without weakening the completed startup gate.
2026-11-30 Next: wire evidence promotion into MigrationRollout with an explicit receipt flag and paired completed inventory; publish only after transfer and test startup gate acceptance plus rollback/quarantine handling.
2026-11-30 Next: exercise receipt-aware rollout with a real weighted source receipt and first-start Node.Start restore matrix; current CLI/controller wiring only binds offline completed evidence and keeps the startup gate strict.
2026-11-30 Next: drive the new promote command after a real weighted seed/Node.Start run, then bind publication for every Authority runtime directory; current helper still promotes one destination directory per invocation.
2026-11-30 Next: expose the tested per-runtime receipt promotion through the production operator flow and add native manifest/rollback rehearsal; do not claim cross-host or power-loss from this same-host process test.
2026-11-30 Next: add per-runtime evidence rollback/quarantine and a real weighted receipt/native-manifest rehearsal; current rollout map only makes multi-member publication explicit and fail-closed, with no cross-directory atomicity or cross-host/power claim.
2026-11-30 Next: continue multi-runtime rollback/quarantine and real operator drain/fence rehearsal; pre-stop manifest validation only narrows the local bad-config stop window.
2026-11-30 Next: drive a real weighted receipt/native-manifest/operator drain-fence rehearsal through the two explicit runtime maps; local per-directory rollback is wired but does not qualify production cutover or cross-host/power.
2026-11-30 Next: drive a real weighted receipt whose native manifest is produced by the stopped native executor, then rehearse drain/fence and rollback; current digest/domain gate does not qualify native transaction or production cutover.
2026-11-30 Next: bind the receipt/native-manifest/per-runtime maps to a real weighted source operator run; target-state rehearsal is now measured but does not close production engine cutover or physical-failure qualifications.
2026-11-30 Next performance work remains bounded server-side evidence or production Files consumer with a fresh budget; TransactBatch lock scope is too small for the historical ~20× gap. Preserve Sync/quorum/RF3/Lease/CAS and migration OPEN items.
2026-11-30 Next performance evidence remains a fresh bounded server-side/Files consumer measurement under the cumulative 1M guard; publication size preflight is local only. Preserve all migration/operator/physical OPEN items.
2026-11-30 FastCDC local preflight is now genuinely linear after `23b05561`; do not turn this into a formal throughput or historical 20× qualification claim. Continue receipt-aware Authority restore/operator work.
2026-11-30 Authority netns/veth gates are re-bound to current HEAD `dca71fd3`; next rollout work remains explicit operator drain/fence and first-start receipt-aware executor, without broadening same-host evidence to cross-host or power-loss.
2026-11-30 Fresh-seed rollback now preserves failed initializing members safely; next is explicit first-start restore/finalize orchestration with activation held until all members complete, not a gate bypass.
2026-11-30 Seed rollback is now reachable from the operator CLI; next production rollout step is still a sidecar-bound first-start restore/finalize executor with activation held until all members complete.
2026-11-30 Next: implement the explicit per-member first-start restore executor using the sidecar under existing apply ownership. Require all-member completion/finalize and activation hold before serving; quarantine and rollback must be rehearsed. Do not accept an initializing inventory as completed evidence or reinterpret weighted WAL. The sidecar alone is not a production cutover.
The sidecar command is only the preflight/publication step; next must bind Node.Start completion for every member and hold activation until the coordinator promotes the complete evidence set.
The bundle is the coordinator input; next is all-member completed-inventory validation plus an explicit activation hold, with quarantine on any member failure.
Wire this disk-bound preflight into a new rollout phase only with a versioned state migration; do not relax the existing completed-inventory receipt gate or treat the bundle as serving proof.
2026-12-01 Performance next: only pursue a server-side matched A/B that preserves Sync/quorum/Lease/CAS; do not revive global frame buffers or claim the handshake microbenchmark as end-to-end throughput. Keep the formal write gap OPEN until a full current-HEAD matrix passes.
2026-12-01 Next: exercise the post-activation readback recheck with an actual leader loss/re-election and operator rollback rehearsal; preserve target-confirming fail-closed state on any member drift and do not claim cross-host or power-loss evidence.
2026-12-01 Next: exercise first-start seed rollback through real operator drain/fence failure and leader loss while followers remain held; preserve the seed-vs-completed inventory split and local quarantine proof. Receipt-aware native restore, weighted WAL/native conversion, cross-host and power-loss remain OPEN.
2026-12-01 Next: run the phase-aware seed readback through real first-start operator failure and completion promotion; preserve completed-marker/static-evidence behavior and the seed-vs-target rollback split. Receipt-aware native restore, weighted WAL/native conversion, operator drain/fence, cross-host and power-loss remain OPEN.
2026-12-01 Next: use the current real first-start process path to rehearse operator drain/fence failure and seed rollback while followers remain held; keep the normal/race result same-host-only and do not claim weighted WAL/native, cross-host or power-loss qualification.
2026-12-01 After the duplicate snapshot producer-peer guard, continue the operator-shaped drain/fence/leader-loss rehearsal. Keep the HashiCorp map one-to-one, and do not infer weighted WAL/native conversion, cross-host or power-loss from local validation.
2026-12-01 Next remains a real product-binary operator drain/fence/leader-loss rehearsal using the migration-fence CLI and MigrationRollout external commands. Keep this CLI proof gate separate from cross-host, power-loss and weighted WAL/native conversion claims.
2026-12-01 After rebinding the current-head netns gate, implement or exercise a real product-binary migration-fence/MigrationRollout rehearsal with explicit leader loss and held followers. Preserve same-host-only scope and do not infer cross-host, power-loss or weighted WAL/native conversion.
2026-12-01 Next: add a three-process leader-SIGKILL test that installs the replicated control fence, elects a replacement, proves reads/writes stay fenced, then clears and reactivates only after a committed clear. Follow with snapshot v2 fence metadata/compatibility migration and an explicit all-voter capability gate. Keep product-binary rollout rehearsal and cross-host/power-loss scope open.
2026-12-01 The leader-SIGKILL fence test is implemented; after committing it, rerun normal/race on disk4 and bind the evidence to the new HEAD. Then add snapshot-v2 fence metadata and the all-voter capability gate; keep cross-host/power-loss scope open.
2026-12-01 Next: run the HashiCorp capability barrier through a real product-binary rollout/leader-loss rehearsal using isolated disk4 bundles, then implement the offline migration executor and rollback evidence. Keep `CPFS-RFT1` compatibility and fail-closed all-member probes; do not claim cross-host, power-loss or weighted WAL/native conversion from same-host mTLS tests.
2026-12-01 Next: run the corrected HashiCorp target identity gate through the product-binary rollout/leader-loss rehearsal, then continue receipt-aware restore/executor and rollback work. Keep manifest/state identity exact and fail closed before any quarantine mutation; do not claim weighted WAL/native conversion, operator drain/fence, cross-host or power-loss from local tests.
2026-12-02 NEXT: finish the exact-proof batch gate and commit it independently. Then commit the bounded K=16 widening and cleanup-capacity separation with its diagnostic evidence. Data-plane RF3 PUT batching is the next structural candidate, requiring a new capability, per-object receipts and partial-failure/replay tests; do not batch or acknowledge payloads before durable Sync.
ADOPTED `server migration-authority prepare|rollback` at `80f47dac`; its directory-staging-only scope is verified. Next work is multi-member engine-open/member/snapshot wiring and a real migration/rollback rehearsal, with weighted WAL/native conversion and serving promotion still explicit.
下一步优先修复 HashiCorp mTLS hello 对远端 Authority incarnation 只检查非空的问题；比较错误 generation 并补真实三进程异构 incarnation 负控。Files lockOrder 复用已提交，无新吞吐结论。

2026-12-04 Next: exercise the HashiCorp transition consensus gate through the real product-binary rollout/leader-loss path, then implement offline migration executor and fenced rollback evidence. Keep same-host/local proof boundaries explicit.

2026-12-04 Next: continue product-binary HashiCorp migration executor and rollback rehearsal, preserving symmetric inventory path isolation and explicit local-only evidence boundaries.

2026-12-04 Next: continue state8 production-binary operator drain/fence and started fenced rollback rehearsal; preserve the new per-member partial-activation preflight and do not infer serving safety from pre-start local rollback.

2026-12-04 Next: bind the same network evidence to product-binary rollout/operator drain-fence and started fenced rollback; keep netns/veth results separate from cross-host, power-loss and formal performance claims.

2026-12-04 Next: connect the current product netns evidence to the real source operator drain/fence and state8/started rollback rehearsal; keep cross-host, power-loss and old/current performance qualification separate.
2026-12-04 下一步继续完整 source operator drain/fence、started fenced rollback 与远端FSM繁忙窗口；本步新增的 orphan activation-attempt guard 只闭合本机 state8 partial-artifact 回滚边界。正式性能、在线RAID/EC、跨机与掉电仍OPEN。见[记录](../../docs/hashicorp-transition-orphan-activation-attempt-20261204.md)。
2026-12-04 下一步继续完整 source operator drain/fence、started fenced rollback 与远端 FSM 繁忙窗口；current source-fence reread 只闭合本机 stale evidence 双写边界，正式性能、在线 RAID/EC、跨机与掉电仍 OPEN。见[记录](../../docs/migration-rollout-current-source-fence-20261204.md)。
2026-12-04 下一步继续 source operator drain/fence、state8 started fenced rollback 与远端FSM繁忙窗口；本步只修 legacy weighted rollout fence identity 接线，正式性能、在线RAID/EC、跨机与掉电仍OPEN。见[记录](../../docs/migration-rollout-source-fence-id-20261204.md)。
2026-12-04 下一步继续 source operator drain/fence、state8 started fenced rollback 与远端FSM繁忙窗口；本步只补 whole-transition 同 leader 两轮 history/tree 绑定，正式性能、在线RAID/EC、跨机与掉电仍OPEN。见[记录](../../docs/hashicorp-whole-leader-window-history-20261204.md)。

v10 后续待验证：source capture+receipt race/full 门禁与 receipt/capture 漂移负控；state8/first-start 需要另行 versioned consumer，不得复用 v10。

2026-12-04 Authority netns evidence 已绑定当前 HEAD；下一步继续 source operator→target/state8/started fenced rollback 或实际离线 executor，并保持跨物理机/掉电与正式性能边界。
2026-12-04 下一步继续 HashiCorp source operator→target/state8/started fenced rollback；本步只复用单次 rollout 调用内已验证 capture，跨调用仍重读，不能替代 Authority 原子 fenced operation。离线 executor 的 WAL/native/Node.Start、跨目录事务和跨机/掉电资格仍 OPEN。见[记录](../../docs/migration-rollout-source-capture-reuse-20261204.md)。
2026-12-04 下一步继续 source operator→target/state8/started fenced rollback；本步仅把已认证 capture 接入离线 seed 输入门禁，仍不执行 WAL/native/Node.Start，也不闭合 fence→start TOCTOU。保持跨机、掉电和正式性能 OPEN。见[记录](../../docs/hashicorp-seed-source-capture-20261204.md)。
2026-12-04 下一步继续真实 product-binary target/state8/started rollback；seed CLI source-capture 正例/漂移/缺失 membership 已闭合为离线输入门禁，不能替代 source operator drain、WAL/native conversion 或 Authority 原子 fenced operation。
2026-12-04 下一步继续 product-binary target/state8/started fenced rollback；本步仅修离线 executor 双目录锁序并保留 source 复核，不能替代 Authority 原子 fenced operation 或跨目录事务。见[记录](../../docs/migration-executor-lock-order-20261204.md)。
2026-12-05 下一步继续 source operator drain/fence、target/state8/started rollback 与 Authority 原子 fenced operation；sidecar 全集预检只修已知输入导致的 partial publication，不替代跨目录事务、WAL/native、Node.Start、跨机、掉电或正式性能资格。
2026-12-05 下一步继续真实 source operator→target/state8/started rollback；action-scoped flag gate 只防止 CLI/TOML 静默误配，不替代 executor WAL/native、Node.Start、Authority 原子 fence→start、跨机/掉电或正式性能。
2026-12-05 下一步继续 HashiCorp 多成员离线 executor/WAL-native/Node.Start 与 Authority 原子 fenced rollback；当前网络门禁只重绑同宿主证据，不能替代生产切换或跨机/掉电资格。
2026-12-05 下一步先完成 RPC 大帧认证分配优化的完整 normal/race/root/vet/pure-build 门禁并提交；保留 legacy oracle、完整 MAC 字节序和 64KiB retention 上限。随后继续 HashiCorp 多成员 WAL/native executor、operator drain/fence 与 started rollback；远端 FSM busy 仍缺生产可控注入点，不用 debug hook 伪造证据。正式旧/新性能、跨机、掉电、在线 RAID/EC 仍 OPEN。
2026-12-05 当前 `9cee1dd1` 的 Auth HashiCorp netns 回归已重跑并绑定；下一步继续 HashiCorp 多成员 WAL/native executor、operator drain/fence、started rollback 和每矩阵≤1M的正式 old/current 性能，跨机/掉电保持 OPEN。
2026-12-05 下一步完成大帧认证 follow-up 的完整 root/vet/race/build 门禁并提交；之后回到 HashiCorp 多成员 WAL/native executor 与 operator rollout，不能把局部 RPC micro 结果写成端到端提速。
2026-12-05 当前 HEAD `28d3016e` 的 Auth netns 回归已重绑；下一步继续 HashiCorp 多成员 WAL/native executor、operator drain/fence、started rollback 和每矩阵≤1M正式性能。
2026-12-05 下一步完成 HashiCorp quarantine preflight 的 authority normal/race/full/vet/build 门禁并提交；随后继续多成员 WAL/native executor、operator drain/fence 与 started rollback，保持跨机/掉电/正式性能 OPEN。
2026-12-05 当前 Meta 网络门禁已绑定 `c1047598`；继续 HashiCorp 多成员 WAL/native executor、operator drain/fence、started rollback，正式 old/current、跨机、掉电和在线 RAID/EC 仍 OPEN。
2026-12-05 下一步完成超大 metadata streaming 优化的 full normal/race/root/vet/build 门禁并提交；之后继续 HashiCorp production executor/rollback 边界，正式性能与跨机/掉电仍 OPEN。

2026-12-05 下一步完成 oversized-metadata HMAC chunking 的 full normal/race/root/vet/build 门禁并提交；随后回到 HashiCorp WAL/native executor 和 operator rollout，不能把局部内存分配收益写成端到端吞吐。
2026-12-05 Next: continue HashiCorp production executor/member-open/snapshot wiring and started fenced rollback/operator drain; preserve the new runtime-map overlap guard. Same-host netns evidence at `38a55492` does not qualify cross-host, power-loss or formal performance. Source-capture state8 remains a versioned-protocol boundary.
2026-12-05 Follow-up: retain the seed image-binding regression in normal/race/full gates; production HashiCorp switch still requires versioned WAL/native conversion executor, external operator drain/fence, cross-host and power-loss evidence.
2026-12-05 Next: continue HashiCorp WAL/native executor, Node.Start/started rollback and operator drain/fence; RPC size-admission reuse is local CPU evidence only and does not close the distributed confirmation-chain gap or formal old/current performance. Cross-host and power-loss remain OPEN.
2026-12-05 RPC size-admission source and product netns regressions are bound; continue HashiCorp WAL/native executor, Node.Start/started rollback and operator drain/fence. Formal old/current performance, cross-host and power-loss remain OPEN.
2026-12-05 Auth minority cut evidence strengthened; next remains HashiCorp WAL/native executor, operator drain/fence and started rollback. Same-host evidence does not qualify cross-host or power-loss.
2026-12-05 Next: consume the bound pre-start checkpoint through a real multi-process HashiCorp member open/status/readback executor after `StartCommand`; preserve the v4 path binding and fail closed on member unavailability. WAL/native conversion, operator drain/fence, started rollback, cross-host and power-loss remain OPEN.
2026-12-05 Next: consume typed target-status readback after a real three-process StartCommand and bind per-member open/restart/SIGKILL evidence; then continue WAL/native executor, fenced rollback, cross-host and power-loss qualification.
2026-12-05 Next: use the coherent target-status readback after real three-process StartHashiCorpRaft/open/restart/SIGKILL orchestration; it still does not close WAL/native conversion, operator fence/serving, cross-host or power-loss qualification.
2026-12-05 Next: commit the target-status short-write fail-closed output fix, then consume typed readback after a real three-process StartCommand; WAL/native conversion, operator drain/fence, started rollback, cross-host and power-loss remain OPEN.
2026-12-05 Next：在全成员状态读回之后继续接入真实三成员 Authority 的 open/restart/SIGKILL 转移回归，并把 source operator Stop/Fence、WAL/native materialization、started fenced rollback 接成正式生产执行器。当前读回只防止 split/stale target 观测，跨目录原子性、跨机、掉电和正式性能仍 OPEN。
2026-12-05 Next：继续用修正后的 state8 artifact path gate 跑真实三成员 open/restart/SIGKILL；随后接 WAL/native materialization、owner drain/fence 和 started fenced rollback。该 path fix 不改变跨目录事务、跨机、掉电或正式性能状态。
2026-12-05 Next：修复 release_pending 的真实 recovery/activation 缺口并重跑三成员 open/restart/SIGKILL；随后接 WAL/native materialization、owner drain/fence 和 started fenced rollback。当前 path/capture 修复不改变跨目录、跨机、掉电或正式性能结论。
2026-12-05 Next: consume `BeginMigrationOperation`/`EndMigrationOperation` from the versioned started/admitted rollback executor. Bind the hold to exact source fence and operator lifecycle, persist rollback intent before any target teardown, and make partial per-member recovery retryable. Do not claim the hold itself is cross-directory atomic, cross-host, power-loss, or a completed rollback.
2026-12-05 Next: consume the strict started owner/target proof from authenticated product and supervisor paths, recompute target inventory/member/map digests, and persist monotonic pending/completed checkpoints without holding `LockState` during callbacks. Keep End/Observe and a separate closed completion record after all per-member quarantine; do not infer stopped state from status RPC or command exit code.
2026-12-05 Next: wire the live-safe Begin/End response validators into the real Meta/Auth operation client and owner/target lifecycle callbacks; never call the offline fence reader while Authority bbolt remains open.
2026-12-05 Next: connect the live-result boundary to an authenticated owner drain/target stop-readback executor; only a real End response may advance closure, and the synthetic End response test must not be used as durable token-removal evidence.
2026-12-05 Next: connect live proof input to authenticated Meta/Auth owner drain and target stop/readback producers; target status alone must not be converted into stopped proof.
2026-12-06 Next: connect active live checkpoint updates to real owner drain/target stop/readback and per-member quarantine callbacks, then consume a real End result before hold_ended/closed.
2026-12-06 Next: consume live Begin/End checkpoint APIs from a real owner/target rollback executor; do not infer quarantine completion or serving shutdown from response shape alone.
2026-12-06 Next: keep the HoldStarted requirement when wiring real owner/target callbacks; no active checkpoint may bypass the live Begin response.

2026-12-06 After the retry coordinator lands, implement its required authenticated Meta/Auth `OwnerDrain` scope plus target Stop/readback and per-member quarantine clients. Keep the exact operation hold through those callbacks, and preserve cross-directory, cross-host and power-loss gaps as explicit OPEN items.
2026-12-06 Next: consume the marker from a real target open/readback executor while retaining the source owner fence. Keep the CLI's rollback rejection and offline-only boundary; do not infer serving or cross-directory atomicity.
2026-12-06 Next: consume the bound materialization checkpoint from the real HashiCorp target open/readback executor while retaining the source owner fence. The rollout marker only validates immutable offline artifacts; it does not perform WAL/native conversion, Node.Start, serving promotion, cross-directory atomicity, cross-host or power-loss recovery.
2026-12-06 Next: connect the marker-gated target readback to a real owner/target Stop/readback executor and retain the source fence through that lifecycle; the new gate remains coordinator evidence only.
2026-12-06 Next: use `MigrationAuthorityOperationRPC` inside a persistent owner-drain session in Meta/Auth, then add authenticated target Stop/readback and quarantine producers. Do not wrap only Begin in the local Quiesce callback.
2026-12-06 Next: wire `MigrationOwnerDrainAdapter` from a real Meta/Auth lifecycle coordinator while preserving the full local Quiesce lifetime; add authenticated target Stop/readback and quarantine producers. Keep production assembly and cross-directory/cross-host/power-loss claims OPEN.
2026-12-06 Next: retain the single-clock batch validation optimization as a local parser improvement; do not infer end-to-end throughput until a declared <=1M matrix is run with current ELF and full readback.
2026-12-06 Next: use the current-HEAD netns evidence as the network baseline while implementing the real Meta/Auth owner lifecycle and authenticated target Stop/Wait/readback; do not relabel same-host namespace tests as cross-host or power-loss qualification.
2026-12-06 Next: preserve weighted and HashiCorp network gates as separate same-host baselines while implementing authenticated target lifecycle and owner drain; no engine-switch or cross-host conclusion follows from either suite.
2026-12-06 Next: connect the target stop intent to an authenticated supervisor contract that verifies durable identity, returns only Accepted, and lets the parent own cancel/Wait plus post-stop inventory/readback. Preserve the caller-owned Authority hold through the full executor; do not infer stopped state from this marker.
2026-12-06 Next: wire the accepted protocol to a separate supervisor-owned lifecycle that cancels and waits outside the RPC handler, then publishes a versioned post-stop inventory/readback. Keep accepted distinct from stopped and preserve the Authority hold until that proof is durable.
2026-12-06 Next: connect target stop `accepted` to an external supervisor that owns cancel/Wait and durable post-stop inventory. The publisher retry fix is local durability only; do not infer stopped or cross-directory atomicity.
2026-12-06 Next: implement the external supervisor that performs cancel/Wait and post-stop inventory, then publishes this completion marker while retaining the Authority operation hold through quarantine and End. Do not let a marker substitute for process/readback observation.
2026-12-06 Next: keep the Authority operation hold through target completion and quarantine, then add authenticated post-completion inventory/readback and fenced End/rollback integration. Supervisor currently proves only callback ordering and durable local sidecar.
2026-12-06 Next: explicitly wire the callback to Meta/Auth target paths and bounded lifecycle channels, then validate real product Accepted→Run cancel/Wait. Do not classify the method as a migration admin route before its dispatcher is connected.
2026-12-06 Next: assemble the optional handler only from a caller-owned supervisor with exact HashiCorp target path/member and bounded enqueue semantics; keep Run cancellation outside the RPC handler and retain completion/readback proof requirements.
2026-12-06 Next: bind the injected handler to the actual target-root marker/member identity in an external supervisor deployment, then retain Authority hold through completion/quarantine. This seam alone does not qualify production Stop/Wait.
2026-12-06 Target-stop callback assembly is now path/member-bound but still requires an external supervisor to enqueue cancel, Wait, post-stop inventory and completion. Next: real Meta/Auth product process exercise with an owned callback queue, then Authority End/quarantine integration; do not claim production rollout from this seam.
2026-12-06 Target-stop acceptance now avoids duplicate intent marshaling; next remains a real Meta/Auth product process exercise with an owned callback queue, followed by Authority End/quarantine integration. Keep local microbenchmark separate from formal old/new qualification.
2026-12-06 `release_pending` readback gate is closed for the local TOCTOU window. Next: wire the accepted target-stop callback to a parent-owned cancel/Wait supervisor and retain the operation hold through quarantine; do not infer cross-host or power-loss semantics.
2026-12-06 Local product callback→cancel→Run-return bridge is now wired. Next: bind its completion to an authenticated supervisor, target inventory/readback and operation-hold/quarantine checkpoints; keep cross-host and power-loss OPEN.
2026-12-06 Current-head Meta/Auth netns reruns are recorded. Next: exercise the callback bridge through a real authenticated target-stop RPC and bind completion to inventory/readback and operation-hold/quarantine checkpoints.
2026-12-06 Rebind the Auth netns evidence after the helper wrapper change, then exercise a real authenticated target-stop RPC; retain completion/readback and operation-hold/quarantine checkpoints.
2026-12-06 Wrapper-backed Auth evidence is rebound. Next: send a real authenticated target-stop RPC to an owned product process and verify completion/readback before any hold/quarantine transition.
2026-12-06 Real Auth target-stop RPC→Accepted→Run return is covered in same-host netns/veth. Next: bind post-stop inventory/readback and completion to the Authority operation hold/quarantine path; retain cross-host and power-loss as OPEN.
2026-12-06 Current-head Auth target-stop RPC evidence is bound. Next: connect the accepted stop and Run return to post-stop inventory/readback, completion marker, and Authority operation hold/quarantine; cross-host and power-loss remain OPEN.
2026-12-06 Meta now has the same-host authenticated target-stop RPC→Run return gate as Auth. Next: connect both product routes to completion/readback and retain operation hold/quarantine through Authority End.
2026-12-06 Current-head Meta target-stop RPC evidence is bound. Next: connect Meta/Auth accepted stop and Run return to post-stop inventory/readback, completion marker and Authority operation hold/quarantine; cross-host and power-loss remain OPEN.
2026-12-06 Target-stop supervisor duplicate-cancel ordering is classified and fail-closed for unrelated errors. Next: connect its Wait/inventory/completion output to the started rollback target proof and Authority operation hold/quarantine lifecycle.
2026-12-06 Next: assemble real Meta/Auth owner drain, target Stop/Wait/inventory and Authority End/quarantine callbacks through `RunStartedRollback`; the new lock-safe admission seam does not itself close that production lifecycle. Keep cross-host and power-loss OPEN.
2026-12-06 Next network evidence: add a real `compactfs auth` product-ELF netns/iptables gate; until then keep Auth helper and Meta product-ELF evidence separate. Cross-host and power-loss remain OPEN.
2026-12-06 Product Auth netns/CLI gate is now implemented and passed pre-commit. After commit, bind exact normal/race binary hashes and timings; then return to Authority End/quarantine integration. Cross-host and power-loss remain OPEN.
2026-12-06 Auth product-ELF evidence is now bound to current HEAD. Next: assemble real owner drain + target supervisor completion/inventory into `RunStartedRollback`; retain Authority End/quarantine and cross-host/power-loss as open.
2026-12-06 Product Auth gate now persists supervisor completion after CLI target stop. Next: bind a real post-stop target inventory to that completion and feed it into started rollback proof while retaining Authority End/quarantine and cross-host/power-loss as open.
2026-12-06 Response delivery ordering is closed for product target-stop. Next: bind final post-commit product normal/race evidence and connect completion inventory to started rollback proof; Authority End/quarantine and cross-host/power-loss remain OPEN.
2026-12-06 Final Auth response-aware evidence is bound. Next: implement a strict completion/inventory-to-started-rollback-proof adapter, then assemble real Authority End/quarantine callbacks; cross-host/power-loss remain OPEN.
2026-12-06 Next network regressions can rely on explicit liveness after veth isolation; continue binding real target completion/inventory to Authority hold/quarantine. This guard does not broaden same-host evidence to cross-host or power-loss.
2026-12-06 Completion loader now consumes the immutable stop-intent marker and binds path/member/incarnation/digest before adapting target proof. Next: connect authenticated per-member supervisor output and real post-stop inventory to this loader, then assemble Authority End/quarantine; cross-host and power-loss remain OPEN.
2026-12-06 Meta partition gates now include follower liveness guards. Continue binding real target completion/inventory to Authority hold/quarantine; cross-host and power-loss remain OPEN.
2026-12-06 Supervisor strict inventory mode now blocks empty/invalid or legacy empty-inventory completions before started-rollback consumption. Next: connect a real authenticated per-member inventory producer and feed strict completions through the executor; Authority End/quarantine, cross-host and power-loss remain OPEN.
2026-12-06 Manifest-bound completion assembly is available for exact per-member supervisor output. Next: connect it to authenticated external supervisor inventory producers and the started rollback executor; Authority End/quarantine, cross-host and power-loss remain OPEN.
2026-12-06 Next: connect the typed stop/inventory set and strict factory to authenticated Meta/Auth/server-owned lifecycle assembly while retaining the Authority hold through quarantine and End. Do not treat this caller-owned adapter as production CLI, cross-host, power-loss or cross-directory evidence.
2026-12-06 Next: run the remaining Authority/Meta/Auth real isolation matrix with these liveness guards and retain explicit same-host scope; cross-host and power-loss evidence remain external blockers.
2026-12-06 Next: connect the target-owned accepted marker to the authenticated per-member lifecycle supervisor and separately produce durable stopped/inventory/completion evidence. The accepted marker only stabilizes target acceptance ACK retries; it does not prove callback delivery, Run exit, drain, inventory, Authority End, cross-host or power-loss behavior.
2026-12-06 Next: reuse the now-valid per-member Authority roots to wire authenticated three-member Stop→batch inventory, preserving the Authority hold through inventory/quarantine/End. The fixture only proves empty-cut engine-open and target-stop; weighted conversion, cross-host and power-loss remain OPEN.
2026-12-06 Next: bind the proven Auth product batch inventory to the full started-rollback Authority operation hold, per-member quarantine and End path; then repeat the equivalent authenticated Meta assembly. Keep the same-host/empty-cut scope explicit and do not infer cross-host or power-loss semantics.
2026-12-06 Next: bind the proven Auth/Meta product batch inventories to the full started-rollback Authority operation hold, owner drain, quarantine and End path. Keep empty-cut and same-host limits explicit.
2026-12-06 Next: connect the proven Meta batch inventory to a real started-rollback executor with authenticated owner drain, Authority operation hold/End and per-member quarantine. Keep empty-cut same-host scope explicit and do not infer cross-host or power-loss behavior.
2026-12-07 Keep the acceptance matrix source binding synchronized when new network evidence lands; do not promote same-host normal/race netns/iptables passes to cross-host, power-loss, production conversion or formal performance qualification.
2026-12-07 Next: wire the tested `MigrationOwnerDrainSession` into real Meta/Auth Run lifecycles with generation-scoped Quiesce ownership, then bind it to authenticated target Stop/all-member inventory, quarantine and Authority End. Do not treat the primitive or same-host tests as production cutover, cross-host or power-loss evidence.
2026-12-07 Next: exercise the Auth Run owner-drain session against a real authenticated operation Begin/End fixture, then design a generation-scoped Meta equivalent only if retirement can join the session before Files close. Keep target lifecycle/quarantine and cross-host/power-loss gaps explicit.
2026-12-07 Keep the real Auth Run session evidence scoped to one host/process; do not use it as Meta generation, target lifecycle, cross-host or power-loss qualification. Resolve the durable lost-End/session registry design before any Meta integration.
2026-12-07 Next: use the detach seam in a channel-owned generation/session registry before any Meta Files retirement wiring; the registry must route old exact operations to End after local release and fail closed on parent shutdown.
2026-12-07 Next: wire the tested generation registry into Meta `Run`: activate before publishing Files, retire before `active.Store(nil)` and service close, and route the strict operation Begin/End handler through the registry. Keep target Stop/inventory, quarantine, cross-host and power-loss gaps explicit.
2026-12-07 Next: bind the Meta registry to target Stop accepted→wait→all-member inventory, quarantine and fenced rollback/End, then exercise a real multi-process generation retirement. Do not treat the current route/full cmd/server tests as cross-host or power-loss evidence.
2026-12-07 Next: use the Begin-backed owner-drain adapter in the started-rollback executor while keeping End explicit and retryable; do not infer target lifecycle or physical qualification.
2026-12-07 当前 Auth 产品 netns 已补绑 `62dcc73d` 最新构建（normal/race PASS）；后续继续做真实 started-rollback CLI 前，必须单独生成 durable operation/proof/checkpoint，并启动独立 Meta owner。

2026-12-07 Started-rollback runtime path bug is closed in assembly: descriptors must carry full Meta/Auth control endpoints before any dial. Commit and full gates next; then build a real Meta owner + Auth target CLI fixture with durable operation/proof/checkpoint artifacts. Existing Auth target-only netns remains insufficient for complete Begin→stop/inventory→quarantine→End. Cross-host and power-loss remain external blockers.

2026-12-07 Auth 产品 target-stop race 的 EOF
2026-12-07 Next: bind operation-proof evidence to a product-owned started-rollback owner envelope and test it against real Auth/Meta processes. Do not treat the new RPC or local callback as target stop, quarantine, End, cross-host, power-loss or formal performance evidence.
2026-12-07 Owner envelope materialization is now bounded to explicit evidence and identity; next is a real Auth/Meta process producer and target lifecycle. Keep target stop, quarantine, End, cross-host and power-loss separate.
2026-12-07 Next: review and commit the explicit started-rollback owner-proof CLI wiring after full normal/race/vet/pure-build gates; then continue real product owner/target artifact production and Authority End/quarantine rehearsal. Do not synthesize proof or claim a complete lifecycle.
2026-12-07 Next: continue HashiCorp Authority engine production wiring and real three-member migration/rollback artifacts. Keep current network evidence same-host only; cross-host and power-loss remain external blockers.
2026-12-07 Next: build the real product-owned owner/target artifact harness for started rollback; retain the stable CLI validation and do not synthesize lifecycle evidence.
2026-12-07 Next: continue real product-owned started-rollback owner/target artifact assembly; keep inventory digest reuse scoped to local optimization and do not claim formal throughput.
2026-12-09 Next: operator snapshot × started-rollback control-only 已修复并有三进程产品 PASS；不要重复放宽 restore。下一优先级回到 HashiCorp 生产切换剩余项：server 端 follower drain forwarding（exact term/leader、单次 mutation）、生产 supervisor/审批/审计、动态 AddVoter/RemoveServer 与 >3 成员；然后重跑 started-rollback under supervisor。写路径保持 pending：真实 product 10k/100k off/auto 矩阵、32-parent；RAID/EC 做 commit-record 主发布失败与长稳态；direct/session 只差长分区/跨机/掉电。所有跨机/物理掉电/24h/正式性能仍为外部阻塞。
2026-12-09 NEXT（写路径）：多目录 create/whole-file batch 已接线并通过 fs/cluster/files 130s；下一步增加 32-parent/多目录 benchmark 与 1k/10k paired A/B，证明 coalescer 合并收益与低并发无退化，再决定是否调整默认窗口。
2026-12-09 Next: product K=8 journal shape now proves one v4 release event for eight exact leases (26 commands / 18 Authority Tx, `-count=3`). Next run the native crash-prefix matrix with fused v4 enabled for `before-native`, `after-native-sync`, `after-proof-confirm` and `after-durable-closed`, including cold replay and zero remaining leases, then the matched 8/32-writer A/B against per-lease v3. Keep cross-host, power loss, 24h and formal performance OPEN. See docs/writepath-release-batch-v4-20261209.md.
2026-12-09 Next: fused v4 crash-prefix is closed on the same host (12/12, cold replay, zero leases); the remaining write-path work is the matched 8/32-writer A/B against per-lease v3 and an independent-process/fixed-cost profile. Then return to the user-priority tracks: HashiCorp production switch/started-rollback under supervisor, RAID/EC online fault+rebuild 100k audit, and direct/session remaining gate inventory. Keep cross-host, physical power loss, 24h and formal performance explicitly OPEN. See docs/writepath-release-batch-v4-20261209.md.
2026-12-10 Next（五条线执行顺序）：P0 HashiCorp 生产切换——先只读审查 `/root/compactfs-authority-engine2`，然后以 fail-closed 方式补齐 engine open/snapshot/member 接线与真实三节点 Authority 生命周期；生产默认在完整证据前保持 weighted。P1 写路径——基于 `628daf77` profile，只改一个保留 Sync/RF3/Lease/Fencing/CAS 的持久边界候选，跑 SIGKILL prefix 与同 ELF 10k c8 交错 A/B，负收益回退；不得重复全局锁外移。P2 started-rollback——把已通过的五成员同宿主链扩到外部 supervisor/生产 operator 组合，明确 `>5`、跨机与掉电边界。P3 RAID/EC——补在线故障叠加重建期写的最长可行窗口与物理介质缺口，严守每矩阵 1M 操作上限。P4 direct/session——完成有界 churn/重连门禁归档。跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能仍为外部 OPEN。
2026-12-11 Next（rollout target production-address gate 已闭 scoped）：先完成 package/full test、vet、build 并单独提交；不要重跑同一 focused 矩阵。随后等待 exact-SHA direct/session soak 收敛，再做同 ELF 的写路径 100k/性能候选与 RAID/EC 在线故障、started-rollback operator 边界；跨机、物理掉电、24h 与正式性能仍 OPEN。见 docs/migration-rollout-target-production-preflight-20261211.md。
2026-12-11 Keep the production rollout gate honest: the new chain test is in-process only; next qualification must invoke the built `compactfs server migration-rollout preflight` against real non-loopback target configs and a real source quorum before any operator cutover. Cross-host remains external.
2026-12-14 下一步 raw-first：在 `fs/cluster/files` 接入独立 bounded compactor worker。写入仍须先完成 RF3+namespace durable mapping；worker 读取 raw、异步编码、调用 placement replacement，再以 namespace expected-ref CAS 替换。必须覆盖 worker 停止/重启扫描、并发 writer、旧 client capability=false、SIGKILL 前后和 compact 失败重试，不能先切生产默认。
2026-12-14 Next: wire `AsyncCompactor` into `ServerConfig`/namespace lifecycle and advertise a default-off raw-first capability. Direct client must send raw and commit only after RF3+namespace durable mapping, then enqueue exact refs; reconnect must treat the capability as immutable. Add old-peer=false, SIGKILL/restart scan and whole-file/append paths before any A/B.
2026-12-14 Next: exercise the newly assembled `server meta --raw-first` worker with a same-host replacement/SIGKILL restart and namespace scan, then run a raw-first vs synchronous A/B on `/srv/compactfs-xfs/disk2` only. Bind remote/compute codec behavior separately; no /data1 or production switch.
2026-12-14 Next: run the matched raw-first/synchronous disk2 A/B with the same three RF3 Local Data roots and explicit write/fsync/backend-drain timing; record compression-worker queue/scan/replace failures and do not turn same-host results into remote or formal qualification.
2026-12-14 Next: commit and run the matched disk2 A/B after the logical-version fix. Report foreground confirmation separately from backend drain; the initial 64 KiB/10-object run is only same-host evidence and does not yet meet the 100 MB/s target.
2026-12-14 Next: the disk2 A/B is done and raw-first is a c=1 latency win but an aggregate-throughput loss (see ISSUES). Do not tune worker counts to chase the regression. The 100 MB/s target needs the real foreground cost attacked: profile one 64 KiB direct write into RF3 PUT fan-out, fsync, Authority range and post-commit Sync, then remove a redundancy that preserves every durability boundary. Keep raw-first default-off.
2026-12-14 Next: 前台 100 MB/s 目标需要攻击真实持久成本。先用 disk2 profile 继续量化单个 64 KiB direct 写的 RF3 fan-out、每副本 fsync、Authority range 和 post-commit Sync 各占多少，不重复已负向的 raw-first 吞吐调参。按成本从大到小只选一个可证明不改变“确认即持久”的冗余屏障删除，再做同 ELF A/B；禁止关 Sync、异步确认或跳过校验。
2026-12-14 Next（direct durability isolation 已完成）：不要再重复 4KiB 同宿主小矩阵。下一步先设计/测试连续 fixed-window 的持久 writer lease 或批量窗口：明确 lease TTL/renew、跨 writer 冲突、close/revoke、SIGKILL 的 committed/Pending 前缀和恢复，再以同 ELF 实测。任何方案不得把确认改成异步、关 Sync、跳过 RF3/完整性或用进程内锁代替 Authority。
2026-12-14 Next（aligned begin+prepare 已实现）：受影响包、race、整仓 test/vet/pure build 和一次 disk2 64KiB/20x 屏幕已完成；提交本次 additive capability + fallback/读回测试后不要重复该宽度矩阵。继续审计 Meta apply/bbolt/native durability 聚合；raw-first 默认仍 off，跨机、掉电、24h 和正式性能仍 OPEN。
2026-12-14 Next（GPU 远程 RAID0 性能）：不要再跑固定副本数矩阵。实现显式单存储服务器远程导出模式，让本地固定 RAID0 backend 由一个 Files 服务独占，存储机与 GPU 都用 remote client 访问同一 namespace；先做 isolated startup/lock 验证，再切换实际 `/cpfs`。随后把 FUSE 默认 remote MaxWrite 提升到服务端协商的 `MaxIO`（当前 1MiB→4MiB 上限由内核裁剪），用一次受控 GPU 顺序读写诊断定位剩余瓶颈。不得并发打开本地 metadata，不能删 `/data1` 或用户数据。

后续工作必须先完成单机服务隔离与锁验证，再触碰实际挂载。
2026-12-14 Next（GPU 远程 RAID0）：先在 storage host 停止本地 core mount 并以 `--local-export` 独占原 RAID0 metadata/backend，再让 storage host 与 GPU 都挂载同一个 Files endpoint；切换前检查 `/cpfs` 使用者，禁止触碰 `/data1`。确认两端 namespace、`df -Th` 和小规模读写后，做一次受控 GPU 网络诊断，才继续优化 FUSE/HTTP 瓶颈。
2026-12-14 Next GPU performance: finish the `ConcurrentWrites` focused race/full validation, commit it separately, then restart only the local-export owner/client binaries and run one identical GPU FIO smoke. Record write/read bytes/sec, SHA/readback and cleanup; if write remains below 100 MB/s, profile the real network/storage path instead of running a broad A/B matrix. Keep old 7420/7450 rollback services and `/data1` untouched.
2026-12-14 Next (GPU remote write): commit and deploy the raw-before-compact scheduler together with the prior body-pool optimization, then run one same-spec GPU FIO write/read plus SHA/cleanup check. Do not repeat unrelated fixed-replica or lifecycle matrices; report raw-pending/pressure observations and keep cross-host/formal qualification OPEN.
2026-12-14 Next (GPU remote write): the one post-deployment diagnostic is bound in `docs/local-remote-raid0-20261214.md` (`94.353/114.276 MB/s` write/read, 14T StatFS, SHA/cleanup PASS). Do not rerun that workload or fixed-replica matrices; next code work must profile one affected persistence segment and remove only a proven redundant wait while retaining Sync, RF3, integrity, lease/fence and confirmation semantics.
2026-12-14 Next (GPU remote write): deploy the raw quiet-window scheduler with the existing body-pool and 2ms raw-priority changes, then perform only one same-spec GPU FIO write/read plus SHA/cleanup check. Do not repeat prior diagnostics or fixed-replica matrices; if write remains below 100 MB/s, stop tuning this scheduler and profile the remaining persistence segment.
2026-12-14 Next (GPU remote write): the valid `98c9b2b8` deployment run is `92.183/116.914 MB/s` write/read; the prior 30s wrapper timeout is excluded. Stop tuning the quiet window. Inspect one affected compatibility HTTP/control or local raw-persistence segment, implement only a proven wait/allocation reduction with unchanged hash/ACK/fsync semantics, and defer the next single FIO until that code change is verified.
2026-12-15 Next (GPU remote write): deploy the request-bound STS reuse change with prior local-export optimizations, verify both mounts/14T StatFS, then run only one same-spec FIO write/read with SHA/cleanup. Do not rerun the previous diagnostic or unrelated matrices; if write remains below 100 MB/s, stop this auth micro-optimization and inspect the next measured control/raw-persistence segment.
2026-12-15 Next (GPU remote write): `1b367fa3` is deployed and its only valid same-spec run is `93.336/117.016 MB/s` write/read with SHA/cleanup/14T StatFS PASS. Stop tuning authentication and do not rerun FIO; next work must inspect one measured control/raw-persistence wait, preserve body hash/ACK/fsync and only then schedule one diagnostic.
2026-12-15 Next (GPU remote write): raw-cache attribution points to `writer.Store.publishReserved`/XFS writes, so validate the `SyncFileData` (`fdatasync`) change with affected writer/core tests, deploy it with the existing stack, and run one same-spec GPU FIO only after verification. Keep rename+directory fsync and all raw/namespace confirmation edges; do not repeat the profile or unrelated matrices.
2026-12-15 Next (GPU remote write): `b70faaaa` is deployed; its only valid run is `90.780/116.660 MB/s` write/read with integrity/cleanup/14T StatFS PASS and no improvement evidence. Do not rerun FIO. Inspect the fixed per-1MiB `write.plan` control RPC plus HTTP transfer round trip, implement only a backward-compatible local-export fast path that retains body hash/ACK/session ownership, then schedule one diagnostic.
2026-12-15 Next (GPU remote write): `ae4e9a25` is deployed and its only valid same-spec run is `116.965/112.883 MB/s` write/read with SHA/cleanup/14T StatFS PASS. Do not rerun this FIO, O_DIRECT, or unrelated matrices. Treat the write target as exceeded only for this sample; if further optimization is requested, profile one affected HTTP/control or local wait segment, make one boundary-preserving change, and use only affected-package validation before one later diagnostic.
2026-12-15 Next (raw-first): local Data transform removes the second Meta→Data compressed payload transfer only when replacement and raw share RF3; this is an optional same-host mechanism, not a throughput qualification. Do not rerun broad matrices or GPU FIO. Continue with focused transform/CAS failure or crash coverage, then only one new diagnostic if a deployed source change justifies it; remote compute, cross-host and power-loss evidence remain open.
2026-12-15 Next (raw-first): transform crash/reopen prefixes are now covered by the existing focused SIGKILL test. Do not repeat them or GPU FIO without another source change; next code work must target one measured control/raw-persistence segment and keep the same fallback/CAS/Sync boundaries.
2026-12-15 Next (GPU remote write): local-export now avoids per-fixed-chunk compatibility control/body splits for bounded multi-chunk writes; focused integration validation is complete. Do not repeat prior FIO yet. If another deployment diagnostic is justified, deploy this change with the existing stack and run only one same-spec write/read plus SHA/cleanup; otherwise inspect the next measured persistence wait. Cross-host, power-loss and formal performance remain OPEN.
2026-12-15 Next (remote FUSE window): do not repeat GPU FIO or broad Files/Meta/Authority/RAID/EC matrices for this transport hint. If another diagnostic is justified, deploy a new source change first and run one same-spec write/read with SHA/cleanup; otherwise continue source-level control/persistence work while preserving hash/ACK, Sync, Lease/Fencing, CAS and confirmation boundaries.
2026-12-15 Next (foreground compaction/raw deployment complete): source normal/race/full test, vet and pure build gates pass; local-export owner, storage `/cpfs` and GPU `/cpfs` use the raw configuration and one same-spec diagnostic is recorded. Do not change to JSON-RPC or add implicit WriteAt coalescing without a new measured control-plane target; do not repeat the diagnostic or broad FIO/fixed-replica/RAID/EC/long matrices. The approximately 100 MB/s write target, cross-host, power-loss and formal performance remain open.
2026-12-15 Next（旧基准已停）：只使用当前 local-export `7480` 与 GPU `/cpfs`；不要重新启动 `cpfs-remote-20261214`、`cpfs-fio-bench-20261214` 或任何旧 `/mnt/cpfs-fio*` 挂载。性能若继续，先做一个新的源码目标和受影响包验证，再安排单次诊断；不重复固定副本、RAID/EC 或长矩阵。
2026-12-15 Next（当前路径已校准）：GPU `/cpfs` 已由 cron 固定到 `7480`，旧 `7420/7450` 基准已停；当前唯一有效样本为写/读 `95.8/113 MB/s`。不要重启旧环境或重复 FIO；若继续追求提升，先定位新的源码级等待并验证受影响包，再安排单次当前路径诊断。
2026-12-15 Next（raw partial-write quiet window 已实现）：不要重复当前 GPU FIO。下一步审计/实现 RAID0 `Array.ImportFile` 的直接源文件路径，目标是消除 raw cache→array spool→member temp 的重复落盘；必须保持 immutable part/record、hash、owner marker、失败清理和 Sync 边界，先做 backend focused normal/race/vet/build，再部署后只做一轮当前 `/cpfs` 诊断。
2026-12-15 Next（RAID0 direct file import 已实现）：先完成整仓 test/vet/pure-Go build 和部署到 local-export owner/GPU 的 `7480` 当前路径；之后只做一轮同规格 GPU write/read+SHA/cleanup/df 诊断。不要重启旧基准、跑固定副本/RAID/EC/长矩阵；若仍低于 100 MB/s，下一目标再看 proxy HTTP 控制请求与 FUSE 1MiB 请求粒度。
2026-12-15 Next（HTTP 前台写区间已实现）：部署该提交并用一轮同规格真实 `/cpfs` 写入诊断确认是否消除正文间隙；不要重复旧基准或无关矩阵。若仍受限，再按已有 profile 定位下一个已证实的等待点。
2026-12-15 Next (local-export fast write feature, source not yet deployed): run affected Files/cmd normal and race tests, full pure-Go test/vet/build, commit as one independent step, then deploy one exact ELF to the existing local-export owner and GPU client. Inspect request counters and run at most one current-path GPU FIO diagnostic after deployment; do not repeat old benchmarks, fixed-replica/RAID/EC matrices or long tests. Keep the result as real storage-host↔GPU evidence only.
2026-12-15 Next (fast local write deployed): current GPU `/cpfs` write path reaches 112.561 MB/s (107.347 MiB/s) on the 1GbE link with exact `412d8f95` ELF; stop FIO and old benchmark routes. Do not switch to JSON-RPC or rerun A/B/RAID/EC/long matrices without a new measured source-level wait target. The storage-host local `/cpfs` client still has an older deleted image and may be refreshed only as an explicit operational action; it does not invalidate the GPU result.

2026-12-11 Migration rollout target TLS preflight is a same-host, pure-Go static/unit gate on the existing AlmaLinux/linux-amd64 Go 1.26 development host, `CGO_ENABLED=0`, `GOWORK=off`. It uses one real generated ECDSA CA and CA-signed per-member leaves to validate the rollout's per-effective-member chain, SAN, EKU and local pin checks before any source Stop/Fence action. Focused `cmd/cluster` passes 0.106s. This is not a target connection, cross-host, K8s/operator, HSM/KMS, remote-audit, power-loss, 24h or formal-performance result. See [record](migration-rollout-target-tls-20261211.md).
2026-12-11 HashiCorp production TLS preflight is a same-host, pure-Go static/unit gate on the existing AlmaLinux/linux-amd64 Go 1.26, `CGO_ENABLED=0`, `GOWORK=off` development host. It extends the address preflight with local CA/certificate/key loading, chain/SAN/EKU checks and exact leaf-pin identity. Focused command tests and full `cmd/cluster` 53.113s pass. A built `server meta` non-loopback probe on isolated disk4 root `/srv/compactfs-xfs/disk4/mw-preflight-tls-20261211` exited 1 on a missing CA before creating metadata/placement/Authority state or opening its listener. The direct/session exact-SHA 3000-round soak is running separately under `/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211`; it is not yet a result. No cluster, cross-host, power-loss, K8s/operator, HSM/KMS, remote-audit or formal-performance claim. See [record](hashicorp-production-tls-preflight-20261211.md).
2026-12-11 HashiCorp production address preflight is a same-host, pure-Go static/unit gate on the existing AlmaLinux/linux-amd64 Go 1.26, `CGO_ENABLED=0`, `GOWORK=off` development host. Focused `cmd/cluster`/`cmd/server`/`cmd/auth` consensus tests and the full `cmd/cluster` package pass. A built `server meta` negative probe on isolated disk4 root `/srv/compactfs-xfs/disk4/mw-preflight-T9cdbx` exited 1 before creating metadata/placement/Authority state or opening its HTTP listener. This environment entry does not upgrade the gate to a cluster, cross-host, physical power-loss, Kubernetes/operator, HSM/KMS, remote-audit or formal-performance result. See [record](hashicorp-production-preflight-20261211.md).
2026-12-11 Mixed direct+FUSE publish-close A/B on the single AlmaLinux host (kernel/OS captured in each report), Go 1.26, `CGO_ENABLED=0`, `GOWORK=off`, 96 logical CPUs, disk4 evidence `/srv/compactfs-xfs/disk4/compactfs-mixed-pubclose-8F46aQJs`, clean `d39f806b`, runner-built ELF `cc4e42ca...`. Four fresh clusters ran off/auto/auto/off with 24 SDK + 8 kernel-FUSE writers over 10,000 x 4 KiB files. All cells passed 0 failures, full readback, direct `durable_closed`, lane overlap, RF3 20,000-path/SHA correlation and clean teardown. Paired medians: wall -15.356%, effective window -17.203%, stage throughput +18.141%; direct p50/p95/p99 -24.934%/-44.847%/-42.461%, FUSE p95/p99 -37.243%/-45.554%, FUSE p50 +1.545%. Start load averages were 4.53/10.60/11.62/11.07. Same-host sequential diagnostic only; default remains off and cross-host, power loss, torn write, 24h and formal performance remain OPEN. See [record](writepath-mixed-publish-close-ab-20261211.md).
2026-12-11 Current-head five-track revalidation at HEAD `0dd7441f` ran on the same single-host AlmaLinux/linux-amd64, Go1.26, CGO0/GOWORKoff environment with product ELF SHA-256 `48488bfe...` and evidence root `/srv/compactfs-xfs/disk4/mw-current-head-reval-20261211.UrEC3a`. HashiCorp three-voter supervisor+leader SIGKILL PASS 8.69s, six-member started-rollback→reverse→weighted PASS 18.68s, RAID10/EC dm EIO with rebuild writes PASS 0.83s, and direct/session supervisor/fence/reconnect 3 rounds PASS 8.029s. Same-host loopback/SIGKILL/dm EIO only; no `/data1` access and no cross-host or power-loss claim. See [record](multiwriter-current-head-revalidation-0dd7441f-20261211.md).

2026-12-11 HashiCorp supervisor systemd restart runs on the same single-host AlmaLinux 10.2/linux-amd64, systemd 257, Go1.26, CGO0/GOWORKoff (`-race` uses CGO1) environment. Product ELF `d6a012db...` (clean `73d2d7b1`) ran the supervisor as a transient `Restart=on-failure` unit under `/srv/compactfs-xfs/disk4/compactfs-hashicorp-systemd-restart-112266046`; retained PASS 4.27s, `-count=3` 14.179s, focused race 5.430s. This is a real same-host service manager, not Kubernetes/operator, cross-host, power loss, 24h or formal performance evidence. See [record](hashicorp-supervisor-systemd-restart-20261211.md).

2026-12-11 Three-voter HashiCorp Meta supervision runs on the same single-host AlmaLinux 10.2/linux-amd64, Go1.26, CGO0/GOWORKoff (`-race` uses CGO1) environment. Product ELF `5740c6e8...` launched three supervised HashiCorp Meta voters plus three RF3 Data processes under `/srv/compactfs-xfs/disk4/compactfs-hashicorp-voter-supervisor-3877278603`; the retained run passed in 8.64s, `-count=3` in 27.734s and focused race in 8.209s. This is same-host loopback with real process ownership, not cross-host, physical power loss, an external service manager, 24h or formal performance evidence. See [record](hashicorp-three-voter-supervisor-20261211.md). Clean HEAD `1a5d78bf` rebuilt ELF `d6a012db...` repeated the retained gate in 9.67s at `/srv/compactfs-xfs/disk4/compactfs-hashicorp-voter-supervisor-1856227855`.

2026-12-11 HashiCorp Meta production process supervisor gate runs on the same single-host AlmaLinux 10.2/linux-amd64, Go1.26, CGO0/GOWORKoff (`-race` uses CGO1) environment. Product ELF `5740c6e8...` launched one supervised HashiCorp Meta plus three RF3 Data processes under `/srv/compactfs-xfs/disk4/compactfs-hashicorp-supervisor-272272745`; `-count=3` passed in 11.774s and the retained run passed in 3.539s. This is same-host loopback with one voter only, not cross-host, physical power loss, 24h or formal performance evidence. See [record](hashicorp-meta-supervisor-20261211.md).

2026-12-10 真实产品 ELF 五成员 migrated HashiCorp started-rollback 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff（race 为 CGO1）、disk4 隔离根 `/srv/compactfs-xfs/disk4/mw-five-startedrb-20261210.aBqecT8w`、`.../mw-five-startedrb-count2-20261210.T9G7fVY1`、`.../mw-five-startedrb-race-20261210.n5wL81LX` 完成（PASS，ELF `7c679546...`）：三成员迁移 target 后两次真实 AddVoter 加入 meta-4/meta-5，两空根 voter 均有 typed InstallSnapshot restart；五进程冷重启、五 target stop/proof、五 control copy、control-only、quarantine、End closed、post-closed 读回/新写和 fenced source 不变。normal 10.88s、`-count=2` 11.36/12.28s、race 58.86s，四成员回归 10.86s。仅同宿主 loopback，不是无界成员、跨机、掉电、24h 或正式性能资格。见[记录](migrated-started-rollback-five-member-20261210.md)。
2026-12-11 mixed direct+FUSE c32 diagnostic on the single AlmaLinux host (kernel/OS fields recorded by the runner), Go1.26, `CGO_ENABLED=0`, `GOWORK=off`, 96 logical CPUs, disk4 work `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-f3m9ws3y`, clean `104d906d`, runner-built product ELF `eb16764b...`. One Gateway/Auth, three weighted Meta voters, three independent RF3 Local Data processes, one kernel-FUSE mount and 32 writer processes (24 independent SDK + 8 FUSE POSIX) ran simultaneously over 10,000 x 4 KiB files. It passed 10,000/10,000 readback, 7,500 direct combined+`durable_closed`, 2,500 FUSE verified, RF3 20,000-path/SHA correlation and cleanup (41 owned processes exited; ports and mount absent). Wall 90.935s, effective 82.203s, 121.651 files/s; FUSE p95/p99 1.880/2.252s versus direct 270.899/352.423ms. Start load average `11.76 5.80 4.42` prevents causal attribution. Same-host loopback only; not interleaved A/B, cross-host, power loss, RAID/EC or formal performance. See [record](writepath-mixed-direct-fuse-104d906d-20261211.md).

2026-12-10 真实产品 ELF pair→scalar coalescer 10k A/B 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk4 隔离根 `/srv/compactfs-xfs/disk4/writepair-ab-20261210-LqyK0N` 完成（same-host sequential dirty diagnostic，非资格）：最终同一 dirty ELF SHA `529b117b...`，off/on 各 4 cells × 10,000 个 4 KiB 文件；off/on wall c=1 129.463/133.945s、c2 92.313/93.111s、c4 84.952/72.380s、c8 79.500/58.558s。每 cell 10,000/10,000 `durable_closed`、0 失败、full readback，`rf3_verification=not_run`。off report SHA `7f82a6...`、on `4b94ec...`。同宿主 loopback，不是跨机/掉电/24h/正式性能。见[记录](writepath-coalescer-pair-scalar-20261210.md)。
2026-12-09 真实产品 ELF scalar coalescing 10k A/B 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk4 隔离根 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-ibyc0a6t`（off）与 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-4_nr71ks`（on）通过（PASS，clean `40e724ab`）：4 cells × 10,000 个 4 KiB 文件，off/on 各自 fresh cluster。off 107.78/142.48/156.21/159.72 files/s，on（200µs/max8）97.01/127.25/145.78/207.30；每 cell 10,000/10,000 `durable_closed` 与读回、0 失败。仅 8 线程 1.30x，默认仍关闭。同宿主，不是跨机/掉电/正式性能资格。见[记录](writepath-coalescing-product-ab-20261209.md)。

2026-12-09 真实产品 ELF kernel-FUSE 挂载写路径基线在单宿主 AlmaLinux 10.2/linux-amd64（kernel 6.12.0-211.73.1.el10_2）、Go1.26、CGO0/GOWORKoff、disk4 隔离根 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-e_xnwxl_` 通过（PASS，clean `34fbc450`，binary `387fe9ef…`）：一个 `compactfs mount --foreground` 进程持有远端 Client，c=1/2/4/8 个独立 POSIX 进程各写 1,000 个 4 KiB 新文件（`O_EXCL`+`Write`+`Sync`+`Close`）并全量读回；64.73/107.73/113.35/113.13 files/s，4,000 verified、0 失败，结束 mount 已卸载。不是 coalescing A/B（FUSE 走 core 分块 `WriteAt`），不是跨机、掉电或正式性能资格。见[记录](writepath-fuse-mount-baseline-20261209.md)。

2026-12-08 真实产品 ELF real-source serving leader SIGKILL 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk2 隔离根 `/srv/compactfs-xfs/disk2/mw-run-20261208/meta-source-capture-2380074580` 通过（PASS 11.18s，`-count=2` PASS 22.005s，binary `38b31b34…`）：paused writer（持久租约/handle、published-but-uncommitted RF3 object）留在 served leader，真实 Meta 进程被 SIGKILL，替代 leader term 3 在旧 token 过期前 FenceAll（fence 2→3），旧 handle/lease 的 begin/commit/publish_commit 均 `EBADF`、leases=0，新 handle 成功 commit；被 kill 成员重启追赶，pre-cut/post-cut/failover 文件读回。未写 `/data1`、未停用户服务、未触碰 engine2。仅同宿主 loopback 机制证据，不是跨机、掉电或正式性能资格。见[记录](hashicorp-serving-leader-kill-20261208.md)。

2026-12-08 真实产品 ELF real-source HashiCorp serving 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk2 隔离根 `/srv/compactfs-xfs/disk2/mw-run-20261208/meta-source-capture-2330495938` 通过（`-count=2` PASS 8.41s/8.65s，binary `38b31b34…`）：whole-transition proof（leader sandwich + 三成员 capture + seed/hold/restore/Complete，6 negative 拒绝）、verified serving release plan、逐成员 authorization、served leader `target-meta-2` term 2、`/healthz` 200、direct RF3 读回 pre-cut `before-source-capture`（inode 2，8192 bytes）与 post-cut `after-cut-target.bin` 写入/读回。capture 使用本 fixture 自己的 target Data 显式 SIGSTOP 窗口并等待 in-flight heartbeat 排空，不是产品 drain。未写 `/data1`、未停用户服务、未触碰 engine2。仅同宿主 loopback 机制证据，不是跨机、掉电或正式性能资格。见[记录](hashicorp-serving-from-real-source-20261208.md)。

2026-12-08 真实产品 ELF real-source HashiCorp activation 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk2 隔离根 `/srv/compactfs-xfs/disk2/mw-act-tHlkeWag/meta-source-capture-1804228930` 通过（PASS 7.56s，binary `0f6ae318…`）：三 target Data 空目录、真实 activation transition intent/release、真实三进程 activation complete（leader `target-meta-2` term 2，三节点 Active/Ready），业务仍被 serving authorization 拒绝。未写 `/data1`、未停用户服务、未触碰 engine2。仅同宿主 loopback 机制证据，不是跨机、掉电或正式性能资格。见[记录](hashicorp-activation-from-real-source-20261208.md)。

2026-12-08 真实产品 ELF held HashiCorp target 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk2 隔离根 `/srv/compactfs-xfs/disk2/mw-target-zSKpmN7W/meta-source-capture-2165613825` 通过（PASS 7.68s，binary `0f6ae318…`）：真实三 weighted Meta + 三 RF3 Data 的 capture/receipt 经 root set/seed、三份 first-start restore sidecar+bundle、activation/serving hold、三份 native root materialize，启动三个真实 `compactfs meta`（hashicorp-raft、mTLS、peer pin），选出 leader（term 2）；held 时业务 RPC 与 health 均不服务。未执行 activation/release、未起 target Data。未写 `/data1`、未停用户服务、未触碰 engine2。仅同宿主 loopback 机制证据，不是跨机、掉电或正式性能资格。见[记录](hashicorp-target-from-real-source-20261208.md)。

2026-12-08 真实产品 ELF real-source conversion receipt 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk2 隔离根 `/srv/compactfs-xfs/disk2/mw-convert-ai6EUipL/meta-source-capture-3151415834` 通过（PASS 6.36s）：三 weighted Meta + 三 RF3 Data、认证 capture、preview+fence、停止后离线 Authority/native plan、三成员 TLS target manifest、`PlanHashiCorpAuthorityConversion` 与只读 inspect。receipt 绑定 source fence/Authority/native ID 与 target digest；尚未启动 target HashiCorp 进程。未写 `/data1`、未停用户服务、未触碰 engine2。仅同宿主 loopback 机制证据，不是跨机、掉电或正式性能资格。见[记录](real-source-conversion-receipt-20261208.md)。

2026-12-08 真实产品 ELF live native-preview fence 在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk2 隔离根 `/srv/compactfs-xfs/disk2/mw-preview-Xikp0yF1/meta-source-capture-259832632` 通过（PASS 5.84s）：三 weighted Meta + 三 RF3 Data 进程、认证 capture、writerlease materialize、同一 `Files.Quiesce` barrier 内 preview+fence、fenced 写拒绝、停止全部进程后离线 Authority plan 与独占锁 native plan 复现同一 native ID。binary 为当前 HEAD 的 `bin/compactfs`；未写 `/data1`、未停用户服务、未触碰 engine2。仅同宿主 loopback 机制证据，不是跨物理机、物理掉电或正式性能资格。见[记录](native-preview-fence-20261208.md)。

2026-12-08 真实产品 ELF started-rollback 全生命周期在单宿主 AlmaLinux 10.2/linux-amd64、Go1.26、CGO0/GOWORKoff、disk4 隔离根 `/srv/compactfs-xfs/disk4/rollout-full-1796714870/meta-initialization-rollout-1014298531` 通过（PASS 11.67s，binary `aa7b03f5…`）：三 Meta target-stop RPC、target proof、whole-root control copies、三 `--authority-control-only` 进程（meta-1 term=5）、proof-bound quarantine、control-bound End 到 `closed`。仅同宿主 loopback 与显式 fixture quiesce；未写 `/data1`、未停用户服务、未触碰 engine2；不是跨物理机、物理掉电或正式性能证据。见[记录](started-rollback-full-lifecycle-20261208.md)。

2026-12-07 Test-only Meta/Auth leader census hardening passes focused normal/race tests without enabling real netns gates. It records reachable/unreachable members, treats valid HTTP 503 `/replicaz` JSON as reachable not-ready state, and rejects multiple active-ready leaders or Term/LeaderID drift. No new netns run, `/data1` access, production protocol, cross-host, power-loss or formal performance qualification. See [record](netns-leader-census-20261207.md).
2026-12-06 Follow-up Auth product netns run prepublished only a target manifest under the owned disk4 root and failed before election with the real Authority-migration-manifest-missing log. Artifacts were retained for diagnosis; no `/data1` or service was touched and no PASS was counted. See [record](hashicorp-target-inventory-auth-peer-identity-20261206.md).

2026-12-06 Auth product netns Stop→batch inventory was run with `COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1`, the built pure-Go product ELF, and an owned `/srv/compactfs-xfs/disk4` root. It failed closed on the real peer-identity mismatch described in the record; artifacts were retained for diagnosis, no `/data1` or service was touched, and no PASS was counted. See [record](hashicorp-target-inventory-auth-peer-identity-20261206.md).

2026-12-06 Generic builder test uses caller-owned synthetic manifest, supervisor and state-directory maps under `/srv/compactfs-xfs/disk4`; no state path is inferred from an intent or process path. No `/data1`, services, or engine2 worktree was touched. See [record](hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 Batch-reader focused tests build synthetic completed HashiCorp state under `/srv/compactfs-xfs/disk4`, inspect it only after the stop boundary, then tamper identity and verify fail-closed. No `/data1`, services, or engine2 worktree was touched; no cross-host or power-loss claim is made. See [record](hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 Typed factory focused normal/race runs use manifest-bound temporary intent/completion directories under `/srv/compactfs-xfs/disk4`; the regression removes one stopped marker while retaining completion evidence and confirms the factory fails closed. No `/data1` content, service, or authority-engine worktree was touched. This does not qualify authenticated product inventory, cross-host or power-loss behavior. See [record](migration-rollout-hashicorp-executor-two-phase-20261206.md).

2026-12-06 two-phase target-stop focused normal/race 使用 disk2/disk4 临时目录，先全员 Stop 再全员 inventory；失败后重试复用 stopped marker，不重拨已停止目标。未写 `/data1`、未触碰 engine2；仍不代表跨机、掉电、End/quarantine 或 serving。见[记录](hashicorp-target-stop-two-phase-20261206.md)。

2026-12-06 target-owned stopped-marker 回归使用 disk2/disk4 临时目录，纯 Go normal/race focused 通过；Meta/Auth wrapper 在 clean Run return 后发布，supervisor recovery 不重拨 accepted-only target。未写 `/data1`、未停服务、未触碰 engine2；范围不含 inventory/End、跨机或掉电。见[记录](hashicorp-target-stop-stopped-marker-20261206.md)。

2026-12-06 当前 HEAD `ed4396a3` 的 target-stop accepted-marker focused authority 回归在纯 Go normal/race（0.029s/1.092s）通过；测试使用临时目录，不写 `/data1`，marker 仅是 target-owned acceptance identity，不代表 callback、Stop/Wait、inventory、End、跨机或掉电。全量 normal `go test ./...`、vet、纯 Go build 也通过；首次全量中的既有 cmd/server 偶发三节点健康不足随后单包与全量重跑通过。

2026-12-06 当前 HEAD `6d8bb620` Authority HashiCorp netns/veth liveness-guard 全套 normal/race 在 disk4 隔离目录通过（25.953s/18.297s）；仅同宿主 Linux namespace/veth，未写 `/data1`、未停用户服务、未修改 engine2。`7939c4e5` 的 typed stop/inventory set 仍是 caller-owned assembly，未接 server CLI。

2026-12-06 范围纠偏：当前 Auth HashiCorp netns gate 的子进程是测试 ELF 中的 `TestAuthHashiCorpNetworkProcessHelper`，内部调用真实 `AuthServer.Run`，不是 `compactfs auth` CLI/product ELF；因此 Auth 记录只能证明同宿主 AuthServer.Run 与 mTLS/多数派行为。Meta netns gate 使用独立的纯 Go `compactfs` product ELF；两者的跨机、掉电与正式性能范围仍分别受原记录约束。详见[纠偏记录](auth-netns-scope-correction-20261206.md)。

2026-12-04 disk4隔离目录运行 weighted Auth 三进程 veth/netns normal/race（CGO0/CGO1），2.913s/4.513s；/data1与engine2未触碰。见[记录](auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 disk4隔离目录运行当前Meta HashiCorp iptables/netns normal/race（CGO0/CGO1），9.072s/9.653s；三Meta+三Data真实进程，/data1与用户服务未触碰。见[记录](meta-iptables-network-isolation-20261204.md)。

2026-12-04 本步仅运行 disk2/disk4 私有 Python coordinator 测试，57项全0；未启动 Go workload、未写/data1，未改 engine2。见[记录](old-singlewriter-root-guard-20261204.md)。

2026-12-04 本步Go1.26/linux-amd64（module最低1.25），CGO0/GOWORKoff、raceCGO1，1739输入冻结；disk2 owned cpfs-auth-source-checkpoint-20261204-sejw0_df与短TMPDIR asc.p8399_po。三AuthServer.Run测试ELF与生产CLI ELF分别保留，均同宿主；无/data1/engine2/性能矩阵操作。 见[实现与实测](auth-authority-source-checkpoint-20261204.md)。

2026-12-04 本步disk2自有cpfs-auth-quiesce-20261204-y7xilw_f，短TMPDIR aq.1g6_fb9z；Go1.26/linux-amd64，普通CGO0/GOWORKoff、race CGO1。singleton HashiCorp/native与实际产品Run分列，均同宿主；无性能矩阵，/data1及用户服务未触碰。 见[修复与实测](authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 本步在disk2隔离目录运行真实三weighted Meta/三RF3 Data及三weighted Auth，production CLI经HMAC控制RPC；普通/race/ELF与资源证据见报告。仅同宿主loopback，不替代跨物理机、掉电或正式性能。/data1未触碰。 见[实现与实测](weighted-source-capture-20261204.md)。

2026-12-04 本步Go1.26/linux-amd64、CGO0/GOWORKoff（raceCGO1）、1719输入，disk2 owned cpfs-quiesce-proof-20261204-o9bdlk5n与短TMPDIR qp.ckxfkcdt。旧94源码真实锁死负控与本机Meta/Auth产品回归独立；无/data1/用户服务/engine2或性能矩阵操作。见[记录](files-quiesce-proof-writer-lock-20261204.md)。

2026-12-04 本步单宿主linux/amd64、Go1.26/min1.25、CGO0/GOWORKoff（raceCGO1）；disk2 owned cpfs-coordinator-kill-20261204-0cedkrmw与短TMPDIR ck.yvzmwhcf。1717输入冻结，原产品多进程另加每Step owned coordinator OShelper，仅checkpoints后kill；Meta原owned-Data静止窗口及源夹具范围保留，无/data1/用户服务/engine2/性能矩阵操作。 见[进程恢复与实测](hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 本步单宿主linux/amd64、Go1.26/min1.25，disk2 owned cpfs-rollout-transition-20261204-ij9keppa、短TMPDIR rt.vj1w6w9l；CGO0/GOWORKoff（raceCGO1），1715 Go/module输入冻结。新旧Meta3/RF3Data3与Auth3公开Step回归分开，Meta原静止owned-Data窗口保留；无性能矩阵、/data1/用户服务/engine2改动，非跨机/掉电。 见[实现与实测范围](hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 本步使用单宿主linux/amd64、Go1.26/min1.25，disk2自有cpfs-activation-intent-20261204-85oz7846和短TMPDIR ai.qltejebc，CGO0/GOWORKoff（raceCGO1）。1704 Go/module输入冻结；实际Meta3/RF3Data3与Auth3仍仅同宿主证据，无性能矩阵、/data1或engine2改动。 见[实现与实测记录](hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 本步使用单宿主真实Meta3/RF3Data3与Auth3、owned disk2 cpfs-whole-transition-20261204-8li6c6f4、短TMPDIR，CGO0/GOWORKoff（race CGO1），1698输入冻结。Meta仍是owned-Data静止捕获窗口；无性能矩阵、/data1/用户服务/engine2改动，不构成跨物理机或掉电证据。 见[实现与实测记录](hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 本步 Go1.26/module1.25、单宿主linux/amd64，disk2自有 cpfs-initialization-transition-20261204-zhuojpzb，CGO0/off（race CGO1/off）、短TMPDIR。1693输入冻结，实际产品四组26启动/30按组去重端口、20联合证据/0所属残留；Meta正面采集沿用只暂停owned Data heartbeat窗口，Meta始终运行。没有性能矩阵、/data1/用户服务/engine2修改，不能推断跨物理机/掉电。 见[实现与真实验证](hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 seed-history新回归使用disk2隔离目录、同一Go测试进程的单/三真实mTLS voter和三个toy-native域，不能称三产品OS进程或真实源drain；原Meta/Auth多进程另由main opt-in复验。未用/data1或修改engine2。 见[实现与真实回归](hashicorp-seed-history-verification-20261204.md)。

2026-12-04 本步screen使用同宿主一个test进程内3真实Meta Run/mTLS voters，Ready且Active=false、3compute身份、无Data/自动心跳；3456 RPC，全部activation重试Barrier保留。main资格另跑真实Meta/Auth多进程，CGO0/GOWORKoff、raceCGO1、disk2隔离根及短TMPDIR；不写/data1、不修改engine2。 见[实现与固定A/B记录](meta-registration-cohort-20261204.md)。

2026-12-04 本步仍是单宿主 linux/amd64、Go1.26.0、CGO0/GOWORKoff（race CGO1），disk2 自有证据根 cpfs-serving-history-root-20261204-91dow81b及短 TMPDIR。Meta/Auth为真实产品进程；Meta正面member capture沿用显式仅暂停owned Data heartbeat窗口。未运行性能矩阵、未写/data1、未改engine2。 见[实现与实测记录](hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 本步成员采集使用单宿主真实三Meta/三RF3Data与三Auth产品，CGO0/off、race CGO1/off，disk2隔离根及短TMPDIR，1677输入冻结。Meta采集段显式STOP/CONT仅本次3Data心跳并记录PID/时间，3Meta始终运行；这不是繁忙集群、跨物理机、掉电或性能资格。未写/data1、未停用户服务/修改engine2。 见[接口与实测记录](hashicorp-member-state-capture-20261204.md)。

2026-12-04 serving release qualification：单宿主linux/amd64、Go1.26.0、CGO0/GOWORKoff（race CGO1）；只用拥有的disk2隔离目录，短TMPDIR /srv/compactfs-xfs/disk2/sp.ggqk5zpa。实际Meta/Auth四组26产品子进程和按组去重30端口检查，无所属残留；1,668输入冻结。未写/data1、未停服务、未改engine2，未跑性能矩阵；不能推断跨物理机或实际掉电。 见[执行与实测记录](hashicorp-serving-release-plan-20261204.md)。

2026-12-04 本步仅 disk2 隔离目录、CGO0/GOWORKoff（race CGO1）、实际同宿主 Meta/Auth 产品；26 次 child launch/每变体去重共30端口审计，不是跨机/性能/掉电资格。无 /data1、服务或 engine2 修改。 见[实测记录](hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](auth-native-final-listener-release-20261204.md).

2026-12-04 Actual product capture checks use same-host loopback3Meta+3RF3Data and3Auth, isolated owned disk2, Go1.26.0/module1.25.0; CGO0/off normal/full/vet/trimpath build, CGO1/off race. Final1650 inputs differ from original qualification only by separately committed testfixture repair. No benchmark, /data1, user-service or engine2 mutation; no cross-physical/power loss evidence. See [record](hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. Same-host loopback,raw4KiB/chunk1MiB/backend/c1/GOMAX2/GOGC200; Go1.26/module1.25,CGO0/off,owned disk2 shortTMP only. No /data1/services/engine2 or new cross-host/power-loss action. See [record](multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked Close tests use isolated disk2 short TMPDIR, Go1.26.0/module1.25.0, CGO0/off normal/full/vet/build and CGO1/off race. Fresh core/Files/all3export packages pass; new Memory fixtures are local lifecycle evidence, existing native/Local/SIGKILL tests retained. No new benchmark/product-migration/cross-host/power-loss run or /data1/user-service/engine2 action. See [record](core-linked-close-topology-20261203.md).

2026-12-03 Fused Gate screen used two same-host loopback product clusters, each3weightedMeta/3RF3Data/Auth/Gateway, shared original SDK, c1/raw4KiB/chunk1MiB/backend/proxy/GOMAX2/GOGC200. FixedAB/BA/AB1584files,28joined processes/16rebound ports; NOT_ADOPTED. Owned disk2 only; no /data1/services/engine2 actions. Restored cached full/vet/purebuild CGO0/off with short disk2 TMPDIR. No cross-host/power-loss claim. See [record](files-create-prepare-gate-screen-20261203.md).

2026-12-03 Current SDK diagnostic on clean1a79 uses one same-host loopback cluster: 3 weighted Meta +3 RF3 Local Data +Auth/Gateway, pure Go1.26, raw4KiB/chunk1MiB/backend Sync/c1, 3×(8warm+64measured), disk2-owned roots only. All216 full readbacks/RF3 agree; eight services and six writers joined. Source budget632000 per independent matrix; stopped21DB SHA unchanged and9137 retained KV are observations, not historical write counts. See [record](raft-read-peer-retirement-20261203.md).

2026-12-03 Durable verifier tests use isolated disk2/TMP, Go1.26.0 linux/amd64 with module minimum1.25.0, normal CGO0 and raceCGO1/GOWORKoff. New quorum tests are same-process three actual mTLS Raft Nodes; native integration is singleton namespace bbolt/native+placement+writerlease. Existing opt-in Meta/Auth product regressions remain separately identified. No /data1, service, engine2 write, cross-host/power-loss or performance run. See [record](hashicorp-durable-state-verification-20261203.md).

2026-12-03 Online verification used Go1.26.0 linux/amd64 (go.mod1.25.0), actual same-host mTLS one/three-voter Authority runtime tests with native test participants and actual singleton namespace bbolt/native+placement+writerlease integration; Auth has separate full native/Gob tests. Final sevenpackage normal/race explicitly ran real Meta/Data and Auth first-start fixtures; each round Meta8PASS/9ports, Auth5PASS/6ports plus2source-helper empty stderr (JSON protocol/strictWait0, not PASS lines). Every product port independently rebound, owned helpers absent. Normal/repo/vet/build CGO0, raceCGO1, all GOWORKoff and isolateddisk2/TMP. No /data1, user-service or engine2 writes, no new benchmark/cross-host/power-loss claim. See [online verification](hashicorp-online-native-verification-20261203.md).

2026-12-03 Meta product qualification used same-host loopback pinned-mTLS three actual MetaServer.Run and three Data Run, real native participants/HashiCorp target and three-domain weighted source helper. Original source checkpoint/runtime-copy fence is a controlled fixture, not operator drain/handoff. Normal-v11/race-v12 and main affected normal/race all execute real processes; each final fixture has8 joined child logs and9 rebound ports, no child race reports. All1617 inputs equal main, original EOF FAIL preserved. Normal/full/vet/build CGO0, raceCGO1, all GOWORKoff, owned runtime/TMP only isolated disk2; no /data1, user-service or engine2 writes. Failure injection is graceful EOF/quorum loss, not network partition/SIGKILL/power/cross-host/performance qualification. See [record](meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Native cold replay final environment: Go1.26.0/module1.25.0, Linux6.12.0-211.73.1.el10_2.x86_64, owned disk2 runtime/TMP, CGO0/off normal and CGO1/off race. Final1616 main inputs stay frozen through all five exit0 gates; actual Meta overlay normal/race uses3Meta+3RF3 loopback pinned mTLS,8 joined children/9 rebindable ports each, fixture external proof and graceful EOF failover/minority/recovery. Core precise SIGKILL is process-only; no /data1/user-service action or performance/physical qualification. Other worktree remains clean/read-only7dd4e39d. See [record](hashicorp-native-cold-replay-20261203.md).

2026-12-03 Actual Auth v2 three-process evidence uses Linux/Go1.26.0 (module1.25.0), loopback pinned mTLS, owned disk2 runtime/TMP only; normal CGO0/race CGO1 and GOWORKoff. All1597 Go/module hashes match isolated actual-parent runs and main. Failure injection is graceful EOF process stop, with strict joins and port release, not network isolation/SIGKILL/physical loss. External proof digest is fixture; no /data1 or user-service action. Other engine2 worktree remains read-only clean7dd4e39d. See [record](auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Final live first-start re-election main gates all exit0: Authority normal/race, full repository test, vet and pure trimpath build. Exact1596 inputs frozen (1592 parent unchanged/four modified); final v2 real3process missing/future-term negatives and same-PID new-term write pass normal/race, with old actual FAIL and prior invocation errors preserved. No complete production rollout/performance/physical claim. See [record](hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Final first-start serving-hold main gates all exit0: affected normal/race (Authority, Files, cluster/server/Auth commands), repository test, vet and pure trimpath build. Exact1596 Go/module inputs remain frozen (1577 baseline unchanged,10 modified,9 new); complete source/log/binary hashes and fixture/failure scopes are recorded. Original activation/readback and verified whole-target consumer remain OPEN. See [record](hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 First-start serving-gate tests use isolated disk2 real authenticated RPC/valid-ticket HTTP and real weighted-singleton native Auth admin; canonical completion/proof-set values are explicit fixtures. All normal/race modes keep GOWORK off and temporary data on disk2; no new three-product-process v2 startup, throughput, /data1/service, cross-host or physical-power run. See [record](hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 Consistent store observations tested with real local bbolt MVCC writer/cancel/corruption cases and Linux singleton Node barriers/lifecycle on isolated disk2. Finalfocused normalCGO0/raceCGO1; main affectedfullnormal/race,repository/vet/puretrimpathbuild all0,GOWORKoff. No new product cluster/performance/physical run or /data1/user-service action. See [record](raftstore-consistent-observation-20261203.md).

2026-12-03 One activation counterexample used pure-Go compiled private helper/Authority test ELF,3real mTLS loopback child processes on disk2 and public coordinator APIs; source/native/domain/Meta envelopes are explicit fixtures. Runtime exits1 with exact post-activation digest conflict; strict normal cleanup joins3children,6directhelpers,4commands and releases3ports. Main docs-only all1581 Go/module unchanged,fulltest/vet/build0 with cache reused. No /data1/user service/cross-host/power/throughput claim. See [record](migration-rollout-real-activation-readback-20261203.md).

2026-12-03 Prepared-turnover fixed screen used six fresh same-host loopback3weightedMeta/3RF3Data process clusters on isolated disk2, quiet Go/test window, raw fixed64KiB/backendSync,c1,GOMAXPROCS2/GOGC200; AB/BA/AB,scalar/K8 each384measured+64warm. Exact base4f A/four-production-overlay B/commonSDK remain separate from main6867 ELF. Full-read/RF3/audit/budget pass but scalar speed gate fails; NOT_ADOPTED. No /data1/user-service changes/cross-host/power-loss claim. See [record](files-prepared-turnover-screen-20261203.md).

2026-12-03 Native HeadHash correctness regressions and full main gates ran with isolated disk2 data/TMPDIR, GOWORKoff, CGO0 normal/vet/build and CGO1 race. The real weighted singleton native callback writes/Syncs a test-owned file; no target-product/cross-host/power-loss/throughput claim. Existing dependency/build caches reused; no /data1 or user-service changes. See [record](native-migration-headhash-20261203.md).

2026-12-03 Native-prefix/WAL-suffix A/B used six fresh same-host loopback three-weighted-Meta/three-RF3-Data process clusters under isolated disk2, frozen f95 archive A/B ELFs and one private counted SDK, AB/BA/AB, scalar/K8 each384measured+64warm,64KiB fixed/raw/backendSync, c1, GOMAXPROCS2/GOGC200, pureGo/GOWORKoff. Unique stopped126DB/fullRF3 audit and complete named budget967395/fullreserve pass; page63229 internal diagnostics remain fully checked. Main normal/full/vet/build ran CGO0, affected raceCGO1 with short disk2 TMPDIR and all exited0. No /data1/user-service operation; mainVCS ELF is separately recorded from the performance archive B. This is same-host diagnostic evidence only. See [record](authority-native-wal-suffix-screen-20261203.md).

2026-12-03 Opened-root/fresh-sidecar gates use isolated disk2/disk4 test roots and same-host loopback mTLS child processes. The runtime validator was exercised while real child Authority databases remained open; it only reads static identity files and Lstats the DB. Old-source overlay FAIL logs and current logs remain under disk2/cpfs-opened-finalize-20261203. This supplies no external operator, cross-host, weighted-WAL/native conversion or power-loss qualification.

2026-12-03 Current HEAD `343948de` reran the owned same-host product gates after canonical root staging: Authority HashiCorp netns MajorityIsolation normal 1.664s, Meta HashiCorp real-process isolation 3.966s, and Auth HashiCorp startup/failover 5.237s. All passed with disk4 TMPDIR/work roots; this remains same-host evidence and does not qualify external migration lifecycle, cross-host or power loss.

2026-12-02 [Native batch/proof process-crash regression](files-native-batch-proof-sigkill-20261202.md) uses one Linux child containing three real authenticated network voters and three Local-backed Data HTTP services, short isolated disk2/disk4 TMPDIRs and actual owned-PID SIGKILL. The host kernel/cache remains alive; it supplies no physical-power-loss or three-product-process evidence.

2026-12-02 ADDENDUM: [K8 three-round diagnostic](wholefile-k8-three-round-8b1de811-20261202.md) used clean 8b1de811, Go1.26 pure Go, same-host loopback and one disk2 XFS filesystem. All 6384 files including warmup were fully read back. Runtime GOMAXPROCS2/GOGC200 was declared for all rounds and per-PID observed only for round3; no cross-host or physical RF3 protection claim.

2026-12-01 Public first-start rollback rehearsal used the synthetic migration fixture and isolated test directories; it did not start a target service, touch `/data1`, stop user services or claim external fencing. Normal/race focused runs passed. See [public rollback rehearsal](migration-rollout-public-first-start-rollback-20261201.md).

2026-12-01 Authority netns/veth rerun used short per-test directories under `/srv/compactfs-xfs/disk4`, `CGO_ENABLED=0` normal and `CGO_ENABLED=1` race. The recovery helper checked exact `DomainApplied` maps as well as aggregate status/head hash; no `/data1`, user service or host network route was changed. This remains same-host Linux evidence only. See [applied-cut evidence](authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 Authority source behavior commit `520495a0` Authority HashiCorp netns/veth gates passed on disk4: MajorityIsolation normal/race 1.280/2.498s and ReadAdmissionBeforeLeaseExpiry 15.610/14.588s. Real bridge/namespaces/veth, mTLS ports, majority loss, stale leader rejection, replacement and read fencing were exercised. This is same-host Linux evidence only; cross-host, power loss, operator drain/fence and weighted WAL/native conversion remain OPEN. See [current Authority gate](authority-hashicorp-netns-current-520495a0.md).

2026-11-30 HashiCorp conversion start gate was tested with isolated local authority fixtures only (receipt/target/inventory negative and positive controls); no target process was migrated, no `/data1` touched, and no cross-host/power-loss claim is made. See [start gate](hashicorp-conversion-start-gate-20261130.md).
2026-11-30 Conversion receipt 单元/边界验证在 disk4 隔离 clone 完成（authority normal 61.201s，CGO1 race 98.698s），没有启动迁移目标、没有写 `/data1`，不提供跨机或掉电证据。见 [record](hashicorp-conversion-receipt-20261130.md)。
2026-11-30 Meta HashiCorp iptables gate ran from `/srv/compactfs-xfs/disk4` only: real three-process Linux netns/veth, per-member mTLS Raft ports, owned iptables token chains and short TMPDIR; normal 9.440s/race 9.385s passed. It is same-host evidence, not cross-host or power-loss. No `/data1` or user service was touched. See [record](meta-hashicorp-iptables-netns-20261130.md).

2026-11-30 Files CDC batch verification used an isolated source/data tree under `/srv/compactfs-xfs/disk4/cpfs-files-cdc-batch-20261130.krsf8oyb`, CGO0/GOWORKoff normal and CGO1 race. A full-tree run with an overly long TMPDIR reproduced an existing Unix-socket path-length bind failure; the required rerun used a short isolated disk4 TMPDIR. No `/data1` or user service was touched.

2026-12-02 Create-with-lease three-pair c=1 smoke used frozen baseline `ab640415` and candidate/runner `addeb166` on one host/loopback under disk4, Go pure build/GOWORKoff, one Gateway+Auth, three weighted Meta and three RF3 Data per fresh case. 1000x64 KiB files, backend Sync, actual-path counters; median +3.340669% fails 5%, all smoke cases succeed, c1 candidate 1000 with-lease/0 scalar, c2 995/5 each. No `/data1`, user service, cross-host or power-loss scope. See [result](create-lease-c1-ab-20261202.md).

2026-11-30 Placement batch tests use only short disk4 isolation/TMPDIR, CGO0/GOWORKoff or raceCGO1. Unit Data fixture uses real HTTP/Local writes with receipt:<node> test signatures. Real authenticatedWS3weighted voters plus independent DBs run in one process; native recovery cases use1voter. Seven final QA roles pass, no new benchmark/cross-host/power-loss evidence. See [publication batch](placement-publication-batch-20261130.md).

2026-11-30 CPU diagnostic used disk4 isolation and frozen6a020de3 product/shared SDK, three weighted Meta/RF3 Data/Auth/Gateway on one host/loopback, raw4KiB/1MiB chunk/backend Sync. Official pprof only sampled actualleader Meta1/Data1, fixed64warm+128writes/fullreads atc1/c8; four3s HTTP profiles and all owned processes/readers/ports joined,36/36 checks. No cross-host/power-loss/A-B claim. Cumulative820180. See [CPU evidence](multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](rpc-frame-encoder-screen-20261130.md).

2026-11-30 External single-check screen NOT_ADOPTED: same-host3Meta/RF3, fixed3pairs, c1median+1.1052%<5%, c8+0.6485%; 705/705 integrity and zero operation failures do not grant adoption. Source never merged; cumulative599310 includes physical/logical/files and samples. [Evidence](core-external-single-check-screen-20261130.md).

2026-11-30 Auth native snapshot combination uses owned disk4 data/TMPDIR, one real weighted source process and three static mTLS HashiCorp processes with actual Auth DB/API, public manifests and held runtime inbound. Full normal/actual-race passes; no full CLI rollout, cross-host, physical power-loss or throughput claim. See [record](auth-native-authority-snapshot-20261130.md).

2026-11-30 Producer snapshot binding uses real3process static mTLS HashiCorp group with test-domain callbacks, owned disk4 files/TMPDIR and dynamic retained listeners; default runtime install/cold-reopen/append7 normal/race pass. This is same-host loopback, not real Auth native/cross-host/physical-power-loss or throughput. See [record](hashicorp-snapshot-producer-binding-20261130.md).

2026-11-30 Long-Incarnation regression uses real MetaServer.Run, one weighted voter, three Data services and dynamic Gateway/RPC in one Go test process; disk4 data/TMPDIR only, normal CGO0/race CGO1/GOWORKoff. This is not separate-process/cross-host or throughput evidence. See [record](meta-long-incarnation-activation-20261130.md).

2026-11-29 release/acquire screen used only disk4 isolation: three equal weighted Meta + RF3 Data + independent Auth/Gateway on one host/loopback, raw4KiB/1MiB chunk/backend Sync, GOMAXPROCS2/GOGC200/CGO0/GOWORKoff, shared SDK, no cache drop or user-service changes. Source/actual ELF and full six-case results are bound in [report](files-release-acquire-screen-20261129.md); same-host evidence only.

2026-11-29 Current corrective Meta/Auth HashiCorp product netns/veth runs pass at `11daf32c` plus the fallback fix (Auth 4.28/4.92s; Meta 15.79/17.14s normal/race) using disk4 roots. The earlier 45.57s Auth no-leader run is retained as a failed regression diagnostic. Same-host Linux only; see [evidence](meta-auth-hashicorp-netns-current-11daf32c.md).

2026-11-29 Current HEAD `917ee031` Authority HashiCorp netns/veth gate rerun passed normal/race on disk4: MajorityIsolation 1.30/1.46s and ReadAdmissionBeforeLeaseExpiry 12.52/19.86s. The live stale rejoin probe remained at the replacement cut before catch-up; owned namespaces/processes were cleaned. This is same-host Linux evidence only and does not qualify cross-host networking, physical power loss, operator drain/fence or weighted WAL/native conversion. See [current Authority gate](authority-hashicorp-netns-current-917ee031.md).

2026-11-29 live weighted source→HashiCorp seed process gate 在 disk4 TMPDIR 通过（normal/race 1.48/2.10s）：真实 source planner/reopen/capture/membership/fence 后三成员 mTLS child 启动、身份和 domain readback、leader replacement 全部通过；只限同宿主 loopback，不覆盖 WAL/native conversion、operator fence、跨机或掉电，见 [记录](authority-hashicorp-live-source-seed-process-20261129.md)。

2026-11-29 T 使用 disk4 隔离目录、CGO0/GOWORKoff/GOMAX2/GOGC200、三 weighted Meta+RF3 Data+独立 Auth/Gateway loopback；产品 ELF 与 SDK 来源单独绑定。它没有跨物理机或掉电含义。见 [阶段诊断](multiwriter-meta-phase-diagnostic-20261129.md)。

2026-11-29 P screen为disk4同宿主loopback、三等权weighted Meta(priority100/80/60)/三RF3Data/Auth/Gateway，三对c1/c8各1000×4KiBraw/1MiBchunk/backendSync+64warm/fullread，GOMAX2/GOGC200、不drop cache。baseline1419/c275、private最终1422/ce1；主树未引入候选。QA原7→9→later7仅离散cut，未授跨机/掉电资格。 见[拒绝记录](raft-commit-piggyback-screen-20261129.md)。

2026-11-29 D诊断位于disk4 cpfs-writepath-span-20261129.3k0cl1ts，clean dc22056产品/私有SDK不同源及ELF，Go1.26/CGO0/GOWORKoff/GOMAX2/GOGC200；同宿主loopback三等权Meta(priority100/80/60)/三RF3Data/Auth/Gateway，c1/c8各1000×4KiBraw/1MiBchunk/backendSync+64warm/全读。XFS /dev/nvme0n1、TMPDIR disk4/tv32，未drop缓存/碰data1；38k spans只按worker并集，单cut资源空不称持续证明。本步六QA已实测全部退出0，见[报告](multiwriter-writepath-phase-diagnostic-20261129.md)。

2026-11-29 离线journal工具主树集成parent ea30115、1419/c27542c5…；normal CGO0/race CGO1、GOWORKoff/GOMAX4、disk4/tv32与既有cache，六QA全0。旧12DB/14输入案例只引用原停止读取，本步未新跑产品或benchmark，见[报告](multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 N screen在disk4 cpfs-native-checkpoint-screen-20261129.35c2opfi，clean dc22056基线/92571d候选、三对c1/c8各1000×4KiBraw/1MiBchunk/backendSync、三等权Meta(priority100/80/60)/三RF3Data/Auth/Gateway、GOMAX2/GOGC200、共享宿主缓存不drop。c1门槛失败候选已撤回；17QA/实际race产品netns与fixed12case只属同宿主。所有数据/TMPDIR在disk4，无/data1/用户服务操作；恢复1417/0a746538六QA全部通过。 见[拒绝记录](authority-native-checkpoint-screen-20261129.md)。

2026-11-29 core fixture在disk4 native-checkpoint artifact的自有 core-topology-fixture-step/checkout验证，parent dc22056、1417/0a746538…；Go1.26/GOWORKoff/GOMAX4、CGO0/race1、TMPDIR disk4/tv32及既有cache。九ELF实际无VCS字段，required产品仅build；定向/六QA见[报告](core-create-publication-fixture-20261129.md)。

2026-11-29 Acquire screen在disk4 kzbzi0tr、clean bf2对9631候选、三对c1/c8/1000×4KiB/raw/1MiB/backend Sync、3Meta/RF3Data/Auth/Gateway、GOMAX2/GOGC200；未改矩阵/缓存/门槛，候选未采纳。最终f9生产+330行测试1417/fde430六QA使用GOMAX4、CGO0/race1，仅build未运行新产品，见[报告](writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC 证据在 disk4 独立 cpfs-rpc-response-retire-20261129.vnn16t0k，parent bf2/1416输入465bc754…；Go1.26/GOWORKoff/GOMAX4、normal CGO0/race CGO1、TMPDIR disk4/tv32。四actual测试ELF均无VCS字段；同宿主WebSocket/Eventual定向完成，完整17QA与独立审核已完成，见[报告](rpc-response-retirement-20261129.md)。

2026-11-29 Files夹具在disk4自有worktree（parent490、1415/45d741…）验证，normal CGO0/race CGO1、GOWORKoff/GOMAX4、TMPDIR disk4/tv32；新两例各200、normal/race共各400 PASS及六QA完成。未跑产品网络或E2E，保留产品ELF2995137c…且实际无VCS字段，见[报告](read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap correctness数据位于disk4 cpfs-weighted-bootstrap-cut-20261128.b68mi4j9，parent0a51faf+1414输入67ed2386…，Go1.26/GOMAX4/CGO0普通-CGO1race/GOWORKoff，TMPDIR disk4/tv32。前两反例/正控真实单voter-native bbolt/Sync，第三为同进程三认证TCP voter关闭follower RPC，不能称netns/跨机/掉电；后续实际八normal/race Meta/Auth netns门禁已显式PASS，四实际ELF保留；原before7/after13 links、后来余1再恢复7baseline为不同cut，18项/47引用审计完成，不证明连续所有权。无/data1或服务操作/吞吐基准。 见[记录](authority-bootstrap-cut-20261128.md)。

2026-11-28 weighted decoder screen固定clean b188 vs dirty f0db1413输入，12个独立cluster/cell、三对c1/c8各1000×4KiB/raw/1MiBchunk，三等权Meta/三RF3Data/Auth/Gateway、backend Sync、Go1.26/GOMAX2/GOGC200/不drop缓存。数据/TMPDIR在disk4；fuzzv1默认corpus cache非全隔离，v2非coverage，v3真插桩且全disk4，不能改写为全轮隔离。候选真实netns八门禁仅同宿主，network before7/after8后来7为不同cut，无/data1服务操作或物理资格。 见[记录](weighted-entry-decode-screen-20261128.md)。

2026-11-28 HashiCorp读准入候选parent43d25de+1412输入6c7c7983…，Go1.26/GOMAX4、normal CGO0/race CGO1/GOWORKoff，disk4独占netns/veth；实际normal/race Meta main ELF和Auth服务helper分别实测。所有数据/TMPDIR在disk4，无/data1或服务操作；只限同宿主，不是跨机/掉电或性能资格。 见[实现与真实验证](hashicorp-read-admission-20261128.md)。

2026-11-28 8cd3639正式3×(1k/10k)位于disk4 cpfs-oldcmp-8cd3639-5kyysuxo：standalone clean detached current/legacy、三等权Meta(priority100/80/60)/三RF3Data/Auth/Gateway、raw4KiB/append1KiB/1MiBchunk/backend Sync、GOMAX2/GOGC200、共享主机/缓存不drop。18检查PASS不授跨机/掉电/1M资格。 见[正式对比记录](old-singlewriter-qualification-8cd3639.md)。

2026-11-28 fresh Gate cohort固定clean603b0da vs dirty1411输入ELF、共同SDK/producer；disk4同宿主3等权Meta/3RF3 Data/Auth/Gateway、4KiB/raw/1MiB chunk/backend Sync、c1/c8、GOMAX2/GOGC200、未drop缓存。3对c8中位+10.3548865741%，120owned空；随后纯Go与真实race产品netns均过，14owned及后续names/link集合清理验证（即时after仍有2owned veth，原快照保留），无/data1或新物理资格。 见[实现与实测](meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files range screen固定clean8986159与dirty候选ELF、共同baseline SDK；disk4同宿主3等权Meta/3RF3 Data/独立Auth/Gateway，1MiB chunk/raw CPU/4KiB文件、backend Sync、c1/c8、GOMAX2/GOGC200、未drop缓存。6case共120owned均退出；candidate c8中位4.9902600961%未达5%而撤回，无/data1写入或新跨机/掉电资格。 见[筛选记录](files-acquire-range-screen-20261128.md)。

2026-11-28 [Meta FD采集](multiwriter-meta-fd-20261128.md)：clean523c6f7、disk4同宿主3weighted Meta/3RF3 Data/独立Auth/Gateway，CGO0/GOWORKoff/GOMAX2/GOGC200；1000×4KiB写受三strace扰动，实际全部线程先attach后barrier，14owned均退出。无/data1写入或新跨机/掉电资格。

2026-11-28 [进程I/O诊断](multiwriter-process-io-20261128.md)：disk4同宿主loopback 3等权weighted Meta(priority100/80/60)+3RF3 Data+独立Auth/Gateway，Go1.26.0/CGO0/GOWORKoff/GOMAX2/GOGC200，2×1000×4KiB写+全读。dirty工具patch与ELF/1397Go-module输入独立冻结；原构建超时保留。verifier UID65534测试仅在private mount namespace绑定disk4临时目录到/tmp，无父权限/全局挂载变更。无/data1写、跨机或掉电增量。

2026-11-28 当前 `b9e5a74` weighted/HashiCorp netns/veth 门禁在 disk4 重新实测：weighted normal/race 22.874/36.336s，HashiCorp Authority normal/race 1.306/2.300s；同宿主 Linux 证据见 [当前门禁](meta-auth-hashicorp-netns-current-b9e5a74.md)，target-state lifecycle 见 [当前 rehearsal](authority-hashicorp-target-rehearsal-current-b9e5a74.md)。跨物理机、掉电、默认 engine 和 native/WAL rollout 仍未闭合。

2026-11-27 Acquire候选筛选仍为disk4同宿主3Meta等权priority100/80/60+1Auth+3RF3Data/Gateway、3pairs×400×c1/c8、256B raw逐Sync、GOMAX2/GOGC200；用户负载/缓存保留，无/data1写入。候选未采纳，不增跨机/掉电资格。 见[未采纳筛选](writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 weighted batch回归为同进程三HTTP节点/独立bbolt与单child SIGKILL；另weighted/Hashi真实多进程普通/race验证原single链。全部数据/cache/TMP disk4，CGO0/GOWORKoff（raceCGO1），无/data1写或新物理资格。 见[实现](weighted-durable-batch-20261127.md)。

2026-11-27 cleanup筛选为disk4同宿主3Meta等权priority100/80/60、1Auth/3RF3Data/Gateway、3pairs×400×c1/c8、256B raw逐Sync、GOMAX2/GOGC200；未采纳，无/data1写或物理资格增量。 见[筛选](cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 [Raft交接验证](raft-replication-handoff-20261127.md)继续使用disk4隔离数据、同宿主HTTP多节点/真实进程与netns；preH CPU诊断单c1 8000×256B、两个20s样本严格处于原SDK写窗口内，用户负载/缓存保留。无/data1写入、跨物理机或掉电增量。

2026-11-27 [namespace单Tx筛选](namespace-native-atomic-screen-20261127.md)仍为同宿主loopback三Meta/三RF3，等权priority100/80/60、Go1.26.0、GOMAXPROCS2/GOGC200；数据仅disk4，用户负载及缓存保留。性能未过预声明门槛，候选未合入；无跨机或掉电增量。

2026-11-27 V在同宿主disk4隔离目录运行真实服务/HTTP/认证RPC普通及race；Go1.26.0、module最低1.25.0、CGO0/GOWORKoff(raceCGO1)，完整root串行无产品重叠。父socket离线只无应用ACK，TCP可握手排队；未写/data1。 见[端口所有权修复](metadata-replica-listener-ownership-20261127.md)。

2026-11-27 S以clean17c+两生产Go/一新test、1377Go/module输入独立验证；Go1.26.0（go.mod最低1.25.0），CGO0/GOWORKoff、race CGO1，disk4隔离目录和短TMPDIR。局部故障复现为真实single weighted voter+native bbolt；产品为同宿主三Meta三RF3，weighted TCP relay/snapshot、Hashi kernel netns/veth，普通/实际race全通过。R三对A/B另有固定GOMAXPROCS2/GOGC200/256B raw/逐Sync矩阵，其未过筛选数据不授S吞吐资格。 见[准入修复](authority-admission-cut-20261127.md)与[拒绝筛选](placement-native-atomic-screen-20261127.md)。

2026-11-27 [P拒绝筛选](direct-publish-commit-lock-screen-20261127.md)使用disk4隔离目录、同宿主loopback的3Meta等权priority100/80/60、1Auth、3RF3Data、Gateway，256B raw每写Sync(true)、GOMAXPROCS2/GOGC200；不碰/data1、不drop缓存/停用户服务。单位owner回归的单weighted voter+Memory Data与两轮真实磁盘产品门禁分开；NOT_ADOPTED不升级跨机/掉电或性能资格。

2026-11-27 [状态锁筛选](files-state-wakeup-screen-20261127.md)及W等待诊断仅用disk4隔离路径，真实3Meta等权priority100/80/60、1Auth、3RF3Data、Gateway，同宿主loopback，256B raw每次Sync(true)，GOMAXPROCS2/GOGC200；无/data1操作/缓存drop/用户服务停止。候选未采纳，临时产品普通/实际race资格不外推生产吞吐或跨物理机/掉电。

2026-11-27 [direct.begin](direct-begin-lock-boundary-20261127.md)证据位于disk4 cpfs-direct-begin-lock-20261127.kism5kux；CGO0/GOWORKoff、race CGO1，1376/720递归Go-module输入稳定。实际weighted与Hashi三Meta三RF3普通/实际race清理通过；AB为同宿主loopback/保留用户负载与缓存、GOMAXPROCS2/GOGC200、3对400c1/c8。c1−0.805%、c8+0.454%无整体收益；未触碰/data1或另一worktree，不作物理资格。

2026-11-27 RPC最终对照基线5267369，disk4 p15owhqb/ab-v2三对fresh3Meta1/1/1(priority100/80/60)+单Auth1/100+3RF3Data+Gateway，400c1再400c8/256Braw/最大1MiBchunk/逐Sync(true)。GOMAXPROCS2/GOGC200/CGO0/GOWORKoff，未清缓存、保留宿主负载且worker窗口无其他taskGo/test/product。micro为默认GOMAXPROCS96，产品race实际CGO1；范围见[报告](rpc-frame-authenticator-20261127.md)。

2026-11-27 listener handoff 使用 disk4 隔离根 o32sqzun/短 TMPDIR，normal CGO0、race CGO1、GOWORKoff；父 socket 在 child SIGKILL 后仍预留端口，可能排队 TCP 连接，不 Accept/TLS/Raft ACK。未触碰 /data1、未停用户服务、未跑性能计时。见[记录](hashicorp-listener-handoff-20261127.md)。

2026-11-27 [post-commit proof](postcommit-quorum-proof-20261127.md)最终绑定5027580+7生产Go、主/产品1368全递归Go-module与718生产输入；disk4隔离、短TMPDIR、CGO0/race1/GOWORKoff。AB三等权Meta priority100/80/60、三RF3 Data、Auth单voter1/100、Gateway；256B raw/fixed1MiB逐次Sync(true)，c1/c8各400每侧2case，GOMAXPROCS2/GOGC200/缓存不清/用户负载保留。仅同宿主loopback诊断，产品netns不冒充跨物理机。

2026-11-26 [Hashi dispatch修复](hashicorp-dispatch-readiness-20261126.md)绑定48f7939+单生产Go改动，1362含全Go和根/嵌套module输入、715生产/module输入；disk4短TMPDIR、CGO0/race1/GOWORKoff，三Meta三RF3 kernel netns普通20.615s/实际race37.020s且清理。单voter回归和baseline诊断另列，不冒充跨机。

2026-11-26 [709百万拓扑勘误](multiwriter-cap1m-topology-erratum-20261126.md)以保留startup argv对应的三Meta文件确认等权1/1/1及优先级100/80/60，不是exec时文件内容签证。原bench worktree已换HEAD，历史/tmp重建示例不作为当前操作方法；本步仅disk4只读元数据补审，没有产品/基准重跑。

2026-11-26 [WAL-only Lease Apply](writerlease-wal-atomic-apply-20261126.md)固定fac94af与同基线+7生产Go，disk4/短TMPDIR，普通CGO0/race1且GOWORKoff。713 canonical生产输入/1359 Go与root mod/sum绑定，另绑go-fuse nested mod/sum两项；真实weighted/Hashi三Meta三RF3普通及实际race产品，AB为同宿主loopback、等权Meta、单voterAuth、256B raw fixed1MiB、逐次Sync(true)、c1/c8、每侧两样本，未作物理资格。

2026-11-26 节点注册退避在disk4隔离clean ba6058d+仅两Go文件验证；使用单voter weighted Authority、真实认证TCP与Data HEAD，非独立三进程/RF3。长TMPDIR曾导致Unix socket路径过长，原失败保留，最终统一短disk4 TMPDIR；命令及结果见 [记录](node-registration-backoff-20261126.md)。

2026-11-26 [Writer Lease 重放幂等修复](writerlease-replay-idempotence-20261126.md)用原 Register/Apply 的实际单 voter Hashi、注入 Apply error、raw committed Pending 与正常重启证明旧代码失败/修后通过。full/race/vet/build及独立三 Hashi Meta/三 RF3 netns 普通/实际 race 通过；只修恢复边界，无吞吐、物理跨机/掉电或完整生产 rollout 新资格。

2026-11-26 [基准权重修复与历史勘误](benchmark-topology-reporting-20261126.md)：14 current raw/14 summary 错误权重已与 42 Meta 配置逐项核定，实际等权/优先级100/80/60；历史拓扑元数据完整资格撤回，原数值与 PASS 原件保留但不能重追认。producer/consumers 已修、200次真实写 smoke 与完整 Go 门禁通过，仅报告正确性，不新增性能或跨机/掉电/生产切换资格。

2026-11-26 pending候选基于b75bd57，disk4隔离root pc00mnfs；主树全门禁通过，711个生产输入绑定独立product/AB，三weighted Meta/三RF3 Data现有产品普通14.445s、实际race42.147s通过。AB四case真实Meta等权1/1/1、优先级100/80/60，raw硬编码weights错误保留并提示；无task-owned构建/测试与测量重叠，见[报告](weighted-pending-atomic-commit-20261126.md)。

2026-11-26 generation修复所有运行数据/短TMPDIR位于disk4隔离根c8bcnd6d；主树全门禁通过，独立eb557a9+完整补丁archive的710个生产输入与主树一致，三Hashi Meta/三RF3 Data的既有产品netns普通16.027s、实际race产品+harness38.109s通过并清理自有资源。新增换代因果注入为本地single-voter真实协议，不能冒充多进程/跨机同场景；无性能测量，见[报告](meta-files-generation-20261126.md)。

2026-11-26 publish_commit候选与对照都基于1fbe7ab，两组交错400文件×c1/c8、256 B raw、1 MiB固定chunk、backend确认、三weighted Meta/三RF3 Data/单voter Auth/Gateway，writeback/read-cache/read-ahead关闭、host page cache未丢、保留共享宿主工作负载；两者同用既有task-owned SDK setup缓存。Hashi三Meta产品netns为独立功能门禁，不能混作weighted性能结果。affected/full/race/vet/build 与普通/实际 race 产品 netns 均通过；两组交错诊断 3200 writes/0 failure，中位 c1/c8 观察 +3.80%/+4.31%，仅同宿主小矩阵，未关闭正式性能差距，见 [报告](direct-publish-commit-20261126.md)。

2026-11-26 HashiCorp native Apply readiness 回归使用 disk4 隔离目录；候选先前实际 race product/netns 的 EOF 原始证据保留，不重写为 PASS。确定性新逻辑/旧表达式负控、actual normal/race product netns 与重新执行的 affected/full/race/vet/build 均按预期通过。只限同宿主测试，不扩大为跨物理机或掉电，见 [报告](hashicorp-native-apply-readiness-20261126.md)。

2026-11-26 full-suite 在 disk4 隔离 TMPDIR 暴露 target inventory 跨秒重试错误，原失败日志保留；本步独立固定时间戳回归，fixed focused/旧源码负控、affected/full/race/vet/build 全部按预期通过。native readiness/RPC 优化均保存后暂离主树，详见 [记录](authority-hashicorp-inventory-idempotence-20261126.md)。

2026-11-26 HashiCorp同live plan native admission增量：原RPC/session/handle与已publish plan在admin Fence前后lookup仍存，原commit必须ESTALE且含ErrStale；Version/Size/Index/Ref、Authority namespace apply watermark和完整正文不变。固定5f82ad6产品真实netns普通20.443s、实际race产品+harness25.887s通过；仅跳过Engine admission负控11.713s精确失败（旧commit成功、水位39→45）。见 [报告](hashicorp-native-admission-netns-20261126.md)。只关闭该同宿主因果回归，完整生产rollout/跨机/掉电仍待验。

2026-11-26 [dcdfbae 正式旧/current 对比](old-singlewriter-dcdfbae-qualification-20261126.md)完成预先声明的3轮×1k/10k：12份raw、22条配对聚合、896,301条工作负载记录，strict verifier/provenance/runtime均PASS且无残留。10k write中位数legacy 2250.352、current 91.898 ops/s，性能差距仍未闭合；只限共享主机loopback c=1，历史3×3 INCOMPLETE保留，不外推100k/1M对照、多Writer扩展性、跨机或掉电。 隔离根为`/srv/compactfs-xfs/disk4/cpfs-oldcmp-formal-20261126.oqils7n1`；8个产品server/case，六轮共48个PID/starttime与48端口最终无残留，无挂载/argv引用。CGO=0、GOWORK=off、GOMAXPROCS=2、GOGC=200；无task-owned构建/测试重叠，但共享宿主负载与少量scratch源码准备/只读检查仍存在，未丢页缓存。

2026-11-26 e7749eb产品的HashiCorp paused-writer netns gate使用disk4隔离根、三namespace Meta/三宿主RF3 Data和harness内Gateway，纯Go17.665s、实际-race产品加race harness29.953s通过。RF3 publish后隔离旧leader/SIGKILL，Expires前Fence与同范围新提交、旧state追赶通过；跳过后续FenceAll负控失败。自有ns/bridge/产品清理且原bridge保持，凭据/失败原log留隔离根；不触碰/data1，也不升级跨物理机、掉电或生产切换资格。见 [报告](hashicorp-paused-writer-netns-20261126.md)。

2026-11-26 current `8bddbdf` 重新复跑 Auth/Meta HashiCorp Linux netns/veth gate：Auth 普通/race 5.937s/7.625s，Meta 普通/race 13.080s/10.970s；使用当前纯 Go `bin/compactfs`、disk4 隔离根，owned namespace/bridge/process 清理完成。单 follower 隔离、多数派提交、双 follower 丢多数派拒写、替代选主、旧 leader/state 重开和 tail 追赶均通过。Meta race harness 的 product binary 仍是纯 Go；所有结果仍是同宿主 Linux 网络证据，不覆盖跨物理机网络、整机掉电、native/WAL target-state 或生产切换。详见 [当前 gate 记录](meta-auth-hashicorp-netns-8bddbdf.md)。

2026-11-26 current `48992ca` 重新复跑 HashiCorp Linux netns/veth gate：Authority-only
三节点 1.456s，三 Meta/三 RF3 Data product 11.991s，均为 `CGO_ENABLED=0`、最终
`bin/compactfs`、disk4 隔离根，owned namespace/bridge/process 清理完成。单 follower
隔离、多数派提交、双 follower 丢多数派拒写、旧 leader 替代和 tail 追赶均通过；结果
另以 `CGO_ENABLED=1` race harness 复跑 Authority 2.671s、product 13.112s（product
spawned binary 仍为纯 Go）；仍只证明同宿主机 Linux 网络，不覆盖跨物理机、掉电、native/WAL
迁移或生产切换，详见
[当前 gate 记录](meta-hashicorp-netns-20261126.md)。

2026-11-26 current `83d1415` 的 Local directory-sync barrier 真实 smoke 已完成：disk4
隔离目录、单宿主 loopback、33 stages、`success=true`、0 failures，cleanup
`still_running_owned=[]`。seed-smoke-data 13.098s、write-c1 15.034s、write-c2
13.332s、append-c1 13.731s、append-c2 14.182s；report/summary SHA 为
`4d2673730c2695170ff193f0808cf66af0ba33fc5492baa3d50954ef7eb89eb1` /
`9994049310f30c3e23f27581b94ed41a528c621e1ce69d033adc10ddeaf3cb8d`。只作同机
正确性/无回归记录，不是正式吞吐、跨物理机、掉电或生产资格，详见 [smoke 记录](multiwriter-local-sync-smoke-20261126.md)。

2026-11-26 current `815dde1` 的 disk4 smoke 已完成：单宿主 loopback、33 stages、
`success=true`、0 failures，cleanup `still_running_owned=[]`。主要 wall time 为
seed-smoke-data 12.883s、write-c1 14.883s、write-c2 13.382s、append-c1 13.882s、
append-c2 14.133s；report/summary SHA 分别为
`8b55a58cd9cc9f60c6579ca620d971522de9da997489a0187bb87d02c018457b` /
`b25b5fdf75a2d82a2412cb59a787198c6ecf7ffc69235c2b0367939a0c13ba34`。本轮只作同机
正确性/无回归记录，不是正式吞吐、跨物理机、掉电或生产资格，详见
[smoke 记录](multiwriter-smoke-20261126.md)。

2026-11-25 current `7ae727a` full HashiCorp product netns/veth gate passed in 10.17s with three Meta and three Data
processes. The private bridge/veth namespaces and product work root were owned by the test and cleaned up; this is
same-host Linux evidence only and does not qualify cross-physical-host networking, power loss or production migration.

2026-11-25 current `7ae727a` RPC frame-size smoke 运行于 `/srv/compactfs-xfs/disk4/compactfs-pprof-dai2hxe1`：
33 stages、`success=true`、0 failure、12/12 profile，owned 进程清零；write-c1 66.959 ops/s、append-c1
73.029、randomwrite-c2 83.983。该复测只绑定同宿主 loopback 和 disk4，不升级端到端性能、跨物理机或掉电资格。

2026-11-25 current `07f882a` Authority-only HashiCorp netns/veth gate was
rerun with temporary state below `/srv/compactfs-xfs/disk4`: the normal run
passed in 1.441s and the `CGO_ENABLED=1` race run passed in 2.502s. Test-owned
namespaces, bridge and temporary state were removed. This is same-host Linux
evidence only; it does not qualify cross-host networking, power loss or
production migration.

- 2026-11-25 current `e50fd9d` 的 disk4 smoke pprof 已完成：单宿主 loopback、1 Gateway + 1 Auth + 3 Meta + 3 RF3 Data，33 stages，`success=true`，12/12 profile 完整，owned 进程清零。原始目录 `/srv/compactfs-xfs/disk4/compactfs-pprof-8xyp8o6b`；仅作 syscall/fsync、JSON、Raft/bbolt 与 GC 热点诊断，不是吞吐资格。

# Multi-Writer 开发环境与基线

## 2026-11-26 current HEAD `dac78fe` netns rerun

当前 HEAD 在 `/srv/compactfs-xfs/disk4` 隔离根复跑 Auth/Meta HashiCorp 产品 netns/veth：Auth 普通/race 6.704s/6.766s，Meta 普通/race 10.086s/11.358s。测试自有 namespace、bridge、process 和临时目录已清理；Meta race harness 的 spawned product binary 使用纯 Go 构建。所有结果仍是同宿主 Linux 网络证据，不覆盖跨物理机网络、整机掉电、native/WAL target-state 或生产切换。

## 2026-11-24 环境增量

- 2026-11-25 current `87de481` 在 durable target-state rollout 接线后复跑 Authority-only netns/veth（1.45s）与三 Meta/三 Data product netns/veth（10.03s），均为 `CGO_ENABLED=0`、disk4 隔离目录，测试自有 namespace/bridge/process 清理完成；只证明同机 Linux 网络，多成员 target-state transfer、跨物理机、掉电和生产切换仍未覆盖。

- 2026-11-25 current `7830a00` 复跑 Authority-only HashiCorp netns/veth gate（1.457s）与三 Meta/三 Data 产品层 netns/veth gate（10.049s），均使用 disk4 隔离工作根并清理自有 namespace/process；结果只绑定同机 Linux 网络，不覆盖跨物理机、掉电或生产迁移。target-member manifest 路径未参与该网络 gate。

- 2026-11-25 新增 `COMPACTFS_META_HASHICORP_PROCESS=1` 的独立进程 gate：三 Meta/三 Data 产品进程，HashiCorp mTLS 每成员使用自有 loopback TCP relay；HTTP endpoint 保持直连，单 follower relay 隔离、双 peer 无多数派、恢复选主和文件读写均在 disk4 隔离根运行。它是同机 Raft transport 证据，不替代 netns/跨物理机、整机网络或掉电资格；工作根默认 `/srv/compactfs-xfs/disk4`，可用 `CPFS_META_HASHICORP_PROCESS_WORK_ROOT` 指定 disk2/disk4。
- 同一 gate 现会在新 leader 提交后终止旧 leader，再用相同 authority/native state 与相同 relay 地址重开旧 Meta，验证启动前 native domain 重建和 committed tail 追赶；仍不覆盖 native snapshot/migration、跨物理机或掉电。
- `c354851` 的显式 `COMPACTFS_AUTHORITY_NETNS=1` 回归在本机 root 环境创建独有 bridge、三 veth 和三个 named netns：单 follower 接口 down 后多数派继续提交，双 follower down 时写入未确认，旧 leader 隔离后新 leader 提交并恢复追赶；独立 guardian 绑定测试 PID/starttime，正常与直接 SIGKILL 终止均无 netns/bridge 残留。该测试默认跳过，结果仅是同机 Linux 网络命名空间证据，不能替代跨物理机、交换机故障或掉电测试。
- `4e959e1` 的 old/current verifier 新增 `--expected-current-commit/tree`，默认历史 formal 身份不变；当前 clean HEAD 的正式报告必须由操作者从同一 checkout 取得 Git object 后显式传入。当前未启动新的正式 benchmark，disk4 旧报告仍保持原始 `INCOMPLETE` 边界。

- 2026-11-24 round f 实际清理 `/data1`：把 5 个已停止、`/proc` 无引用的旧测试根（`fpga-gzip-eightgb-20261101-ll4j3905` 8.57 GB/17,793 文件，以及 `ipdiff`、`xdma-signal-fix`、`fpga-algorithms-20261101-snkvnq9w`、`fpga-rtl-validation-20261031`）按 scan→copy→verify→remove 归档到 disk4 `data1-cleanup-20261124f.Sxt84y`，再发布兼容 symlink；另删除 43 个 0 字节 `.gz`/`.log`。manifest 21,173 条目全量验证，`reference.dcp` 删除后经 symlink 读回 SHA-256 一致。`/data1` used `2,078,113,020 → 2,070,076,040 KiB`（−7.66 GiB），inode `26,170 → 4,959`（−81%），顶层项 `378 → 335`。`datanext2-s3-2t-20261118`、`tiered-vgpu`、`media-gateway`、`jcache*` 未触碰；六块 NVMe 均已挂载，大型基准继续使用 disk4/disk2 隔离目录。见[清理记录](data1-cleanup-20261124f.md)。

- `/data1` 完成第三批可恢复迁移：17 个已停止 CompactFS/测试工件根、2,150 entries、55,328,387 逻辑字节归档到 disk1 `data1-cleanup-20261124c.Cc2DEsZS`，archive 与独立 restore 均全量 verify，再替换为兼容 symlink。`/data1` observed used `2,175,740,792,832 → 2,175,682,560,000 B`，available `1,663,139,602,432 → 1,663,197,835,264 B`；`IUsed=104,506`（未保存精确 before inode，故不报告 delta）。`compactfs-xfstests-full-5yu7jf78` 被活进程 PID 3157507（`cpfs mount`）通过 stdout/stderr 引用，已从候选移除并保持运行。见[清理记录](data1-cleanup-20261124c-report.md)。

## 2026-11-23 环境增量

- 2026-11-23 晚间实际检测：Linux `6.12.0-211.73.1.el10_2.x86_64`、2× Xeon Gold 6336Y / 96 逻辑 CPU、`MemTotal=461141080 kB`、Go `1.26.0`、Git `2.52.0`。`df -hT` 显示 `/data1` XFS 约 2.1 TiB used / 1.5 TiB available（60%），disk4 XFS 约 579 GiB used / 3.0 TiB available（17%）。已完成的历史跨盘清理是可恢复迁移，保留归档；其余活动或未知用户数据不因有空间需求而视为可删除。

- clean `f891429` 的真实 1000 文件小载荷预检已自然结束：本机独立 Gateway/Auth、3 Meta、3 RF3 Local Data、`oldcmp` c=1，256 B data、64 B append；27 stages、read 1000/1000 完整校验，random write/append/write 各 1000 次及 16 样本校验，producer success=true、35 owned 进程零残留；独立采样 8 服务身份已退出、8 端口无 LISTEN。report/summary/manifest SHA 为 `b4872615f1ccfedd8bd4b538e78ccabd5ff61cb967850f596cf57cf9c72931cf`、`f8529417a025492839021a3afea9d8518cafbdb999cb16063d489bef60da2d59`、`5af00a410115069d3d58f1f00973e6fe77084e970b2cd6ef2e52e4861d3a3750`，manifest 两级匹配。原始根 `/srv/compactfs-xfs/disk4/cpfs-small-preflight-lsW6lTho/` 可能含隔离测试身份，应保留但不提交；有并行开发测试，这不是 100k、旧版对比或隔离性能资格。

- clean `db20639` 新 evidence 运行根 `/srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/`，单宿主 3 Meta/RF3，`--profile evidence --data-payload-bytes 256 --append-payload-bytes 64 --stage-timeout 3600 --max-total-hours 6 --min-free-gib 100`；独立 CPU80–87、`GOMAXPROCS=4`、nice10/idle I/O，其他测试仍可能共享宿主和磁盘。该 profile 有 100k 元数据和 c=32 随机读，100k 写、追加和 1M 不在其中；当前状态 RUNNING，保留 log 与 work，尚无结果，不能当作通过。

- 2026-11-23 `/data1` 六个注册 worktree 完成后实际 `df -B1`：used `2,281,070,055,424 B`、available `1,557,810,339,840 B`、IUsed `313,400`；disk4 used `590,697,467,904 B`、available `3,248,182,927,360 B`。该批仅回收约278 MiB，主体仍是受保护/活动数据，不应继续盲目扫描或删除。归档与 restore 都保留在 disk4，记录见[六 worktree 迁移](data1-six-worktree-relocation-20261123T123733Z.md)。

- 2026-11-23 17:50 CST 左右人工空间审计在 `/data1` 的 relatime 挂载上使用普通 `du`、14 个候选根 `os.walk` 与 7 个内部 symlink `readlink`，可能更新被遍历目录和链接的访问时间；操作前 atime 未记录，不能确认变动数量或恢复原值。未对这些目录执行文件内容写入、迁移或删除；后续不把此次审计称为零元数据副作用。[记录](data1-manual-audit-atime-20261123.md)。

- 2026-11-23 `/data1` 第二轮六组工件可恢复迁移已完成并独立复核 PASS：57 个顶层目录、861,807 文件、15,726 子目录、877,536 后代 entries、2,952,819,683 普通文件逻辑字节；原路径均为指向 disk2 归档 `/srv/compactfs-xfs/disk2/data1-relocate-20261123k.gwbftO/data1` 的绝对 symlink。`/data1` used `2,290,138,906,624 → 2,287,352,426,496`，净释放 `2,786,480,128 B`；inode `1,332,024 → 454,488`。四份比较均 PASS，861,807/861,807 文件通过原路径和直接归档两套完整 SHA，metadata/xattr/symlink 零差异；staging 已删除，无活动引用、worktree 或嵌套挂载。归档是当前数据所有者，不得删除。详见[迁移记录](data1-relocation-20261123k.md)与[精简 JSON](data1-relocation-20261123k-summary.json)。
- 2026-11-23 `/data1` 后续只读审计只找到 `/data1/xfs-random-stat` 为可重建候选：100,000 个零字节 `f000000`–`f099999`、3,895,296 B allocated、初始 100,001 inode；可由 `/data1/statbench.go -create` 重建。已无活动引用地将精确目录移到 disk4 唯一归档，不再位于 `/data1`。随后实际 `df`：used `2,287,297,314,816 B`、available `1,551,583,080,448 B`、inode `354,487`；相对移动前 used 减少 `55,111,680 B`、inode 减少 `100,001`。主体仍是受保护用户/AI/FPGA/`datanext2`/`tiered-vgpu` 数据，不能把迁移 symlink 或真实目录当垃圾删除。详见[退役记录](data1-xfs-random-stat-retirement-20261123.md)。disk1/disk2/disk4 各约 2.9–3.3 TB available，Benchmark 使用 disk1/disk2/disk4，不回写 `/data1`。

- 2026-11-23 clean `f97823c` cap1m 已在本文件所载的双 Xeon Gold 6336Y / 96 逻辑 CPU / 439 GiB / kernel `6.12.0-211.73.1.el10_2.x86_64` / XFS 主机完成：单共享 host、loopback、1 Gateway、独立 Auth、3 Meta voter、3 个 RF3 Local Data；51m22s、1M 零字节普通文件/0 目录、c=32 lookup/stat 与 c=1 list 零错误。disk4 在验证时为 3.84 TB 总量、581,496,758,272 bytes used、3,257,383,636,992 bytes free。该结果绑定 clean detached source `f97823cf...`、tree `e3dcc87...`、binary SHA `3bf8c1dc...b1f`；详见[资格报告](multiwriter-cap1m-f97823c-qualification.md)。运行结束后 owned 进程与8个动态端口均为空，随后才进入 main-tree 修改和轻量 go test。

- 2026-11-23 `/data1` 第四轮采用**可恢复移动**而非删除：5 个 jcli writeback cache 目录（101,663,235,456 B）、1 个 1.13 GB gzip 测试 payload 和 333 个顶层 >1 MiB 构建产物/测试 payload（22,408,978,432 B）移到 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123c-1795378350/`。可用空间从 1,300,935,290,880 增至 1,426,142,384,128 bytes（+125,207,093,248 B，约 116.6 GiB）；`candidates.tsv`、`topfiles.tsv`、`df-before/after`、`result.json`、README 均有 SHA-256，可按清单移回。已核对 0 个进程引用、无下属挂载；未触碰 S3 simulator、tiered-vgpu、models/AI、jcache、media-gateway 和活动 xfstests。
- 2026-11-23 第四轮后实际 `df`：`/data1` 3.5 TiB XFS，已用约 2.41 TiB、可用 1,426,142,384,128 bytes（约 1.30 TiB / 1.426 TB）；`/srv/compactfs-xfs/disk4` 可用约 3.2 TiB。后续大型验证继续使用 disk4 隔离目录。
- 2026-11-23 `/data1` 第三轮安全清理后可用空间为 1,300,935,061,504 bytes（约 1.183 TiB / 1.301 TB），已用 inode 9,014,160。该轮按清理工具对 cutoff `2026-11-19T16:00:00Z`、顶层名称和当时活动进程引用的筛选结果，删除 461 个旧 `cpfs-*`/`compactfs-*` 测试草稿目录，共 10,336,534,528 bytes，结果零错误。候选/顶层清单/结果归档在 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123b-1795370454/`，SHA-256 分别为 `6ecd87a8c3fde8cabc2e176c96b556f2ba9958dd23476268de3459a9597f1e1c`、`d42907f32dfc1ace3cf7cbcef5d30ca3a456c52f0a5aee36fa6d68d566af0dcc`、`0c7b1bc0c5653c01f6784c2f06a39e6f72c19d0cdd43330ab6a8e8b454732bbc`，并已用 `SHA256SUMS` 复核。归档可复算候选、删除数和字节数，但不包含清理工具本身、完整 mount/report 排除清单或可复算的进程扫描快照；该 provenance 缺口已记入 ISSUES。
- 2026-11-23 实际 `df`：`/data1` 为 3.5 TiB XFS、已用约 2.4 TiB、可用约 1.2 TiB；`/srv/compactfs-xfs/disk4` 为 3.5 TiB XFS、已用约 210 GiB、可用约 3.3 TiB；`/` 为 892 GiB XFS、可用约 304 GiB。后续大型验证使用 disk4 隔离目录，不默认写 `/data1`。
- 2026-11-23 块层故障测试环境：具备 root、`dmsetup`（driver 4.50.0）、`losetup`（util-linux 2.40.2）、ext4 工具和 `dm_flakey`，`/srv/compactfs-xfs/disk4` 为独立 XFS。真实测试只能在该盘本次创建的 `cpfs-blockfault-*` backing/loop/dm/ext4 上进行，需私有 mount namespace、唯一名称、所有权复核和完整清理；不得与 cap1m/evidence/回环故障或高 I/O 测试并发。`error_writes` 只证明真实 fsync EIO 路径，`drop_writes` 加 SIGKILL/loop-dm 重建只证明成功返回的 payload 未持久，不能称为掉电或 torn-write 验收。
- `/data1` 为 3.5 TiB XFS；2026-11-22 正式 evidence 失败后可用空间约 102 GiB，先清理 88 GiB 废弃 benchmark 和另外 20 个旧目录恢复约 213 GiB。该天只删除 `cpfs-multiwriter-benchmark-*` 废弃工作目录，保留活动 cap1m 与全部 `cpfs-mw-evidence-*` 证据。当前大目录清理见上一条，全部证据仍未触碰。
- 大容量备用盘：`/srv/compactfs-xfs/disk4` 约 3.4 TiB 可用（XFS，独立 NVMe），可用于后续完整 evidence 或大 payload 运行；`disk1`/`disk2` 各约 2.8 TiB 可用。
- 失败 evidence 原始 JSON 已归档到 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/bd7d4b6/`，SHA-256 与 `/data1` 原文件一致。
- 1M cap 证明使用专用 `cap1m` profile：32 个独立 SDK writer 创建 1,000,000 个零字节 regular files，再测 lookup/stat c=32 和 list c=1；该 profile 不保留数据 payload，不替代数据吞吐矩阵。
- 清理或重启基准前必须用 PID/PGID 与工作目录确认没有活动子进程引用目标目录。

实际检测（2026-11-21，本机）：

| 项目 | 检测结果 |
| --- | --- |
| OS / kernel | AlmaLinux 10.2，Linux 6.12.0-211.73.1.el10_2.x86_64 |
| CPU / 内存 | 两颗 Intel Xeon Gold 6336Y，48 物理核 / 96 逻辑 CPU；系统可见 439 GiB，无 swap；当前会话 cgroup 未设置 CPU quota 或内存上限 |
| 文件系统 | 工作目录与 `/data1` 均为 XFS；检测时分别可用约 296 GiB 和 222 GiB |
| 工具 | Go 1.26.0，Git 2.52.0，Python 3.14.8，fio 3.36，gcc，dnf，ip/tc 6.17.0，nft 1.1.5，fusermount3；pprof 由 `go tool pprof` 提供 |
| 设备 | 已有可用 `/dev/fuse`；未发现 `/dev/nbd0`，不对已有设备实施初始化 |
| 基线部署 | 本主机 loopback TCP 动态端口：3 Gateway + 1独立 Auth + 1 Meta + 3 Data + 2 个以上 FUSE 客户端进程；单 voter Meta/Auth；独立 Local Data 目录，RF3，raw 1 MiB 固定窗口，backend sync；本轮不含 RAID/EC、网络隔离或投票多数丢失 |

实际生产二进制对应干净基线 `51f9b7e`，SHA256 `be049ad093ee56200d075f699676d009eb61979d3e2dfa48db0241a340505add`。以下命令已执行：

```sh
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
WORK=$(mktemp -d /data1/cpfs-multiwriter-XXXXXX)
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/compactfs-base" .
python3 scripts/verify-gateway-cluster.py --binary "$WORK/compactfs-base" \
  --work-root "$WORK" --mib 1 --report "$WORK/gateway-base.json"
```

此次 `WORK=/data1/cpfs-multiwriter-Racp62`，报告 `success=true`。验证三个网关入组与持久路由、独立 Data 注册、两个 FUSE 端的 direct/proxy 双路径与完整数据校验、RF3 去重既有 payload 数和字节不变、删除首个文件不影响另一引用、Auth 和 Gateway 分别 SIGKILL 后重启恢复。具体服务动态端口、目录和启动命令在本机报告；不将报告或该目录内的生成凭据提交。全量 Go 测试部分命中缓存。这一轮不是性能测试、跨物理机测试或 Meta 选主测试。

复现建议：按系统包管理器准备 Go（不低于 go.mod）、Git、Python 3.11+、fuse3、fio 和 iproute；没有物理测试节点时使用本地独立 PID/TCP/磁盘目录。没有可隔离的 netns 时，用只绑定自有端口的 TCP 故障代理。每次使用新的工作目录与生成的短期测试身份；先等待 runner 回收其 FUSE 挂载和子进程。保留原始日志后只处理对应 owner 标记目录，勿复用生产数据目录或更改宿主路由。部署与正式恢复见[加权集群部署](weighted-deployment.md)。
2026-11-27 Create durable-generation A/B 使用 disk4 隔离目录、CGO0/GOWORKoff 和显式缓存，绑定 clean `fb7a43e`/`243277f`、真实三 Meta/三 RF3 Data loopback smoke；报告与二进制 SHA 见 [A/B 记录](core-create-durable-generation-ab-20261127.md)。这是同宿主诊断，不是跨机、掉电或正式性能资格。
2026-11-28 当前 `b9e5a74` weighted/HashiCorp netns/veth 门禁在 disk4 重新实测：weighted normal/race 22.874/36.336s，HashiCorp Authority normal/race 1.306/2.300s，纯 Go/race ELF SHA 与命令见 [当前记录](meta-auth-hashicorp-netns-current-b9e5a74.md)。仅同宿主 Linux，不覆盖跨物理机、掉电、默认 engine 或 native/WAL rollout。
2026-11-28 当前 `b9e5a74` HashiCorp target-state rehearsal 在 disk4 normal/race 通过（1.181/2.239s）：真实三成员 mTLS materialize、restart/failover、inventory 与 rollback quarantine 均完成。仅同宿主 lifecycle，不覆盖 WAL/native conversion、跨目录原子切换、operator drain/fence、跨物理机或掉电。见 [记录](authority-hashicorp-target-rehearsal-current-b9e5a74.md)。
2026-11-28 `b461404` 当前 netns 门禁使用 `/srv/compactfs-xfs/disk4/cpfs-netns-b461404-r1` 隔离根：weighted/HashiCorp normal/race 四次 PASS，`ip netns list` 和 owned process 清理为空；未访问 `/data1`。这仍是同宿主 veth 证据，不是跨物理机或掉电证据。详见 [当前门禁](meta-auth-hashicorp-netns-current-b461404.md)。
2026-11-29 current HEAD `21c41a95` 的 Authority-only netns/veth 门禁重新通过（live stale rejoin probe）：MajorityIsolation normal/race 1.15/1.56s，ReadAdmissionBeforeLeaseExpiry normal/race 16.39/14.09s；旧 leader 保持存活、恢复 veth 后第一次事务在 sequence 3 cut 上 fail-closed，资源清理为空，TMPDIR 仅 disk4。仅同宿主网络证据，不覆盖跨机、掉电、WAL/native rollout 或 operator drain/fence，见 [当前记录](authority-hashicorp-netns-current-20261129.md)。
2026-11-28 `48a04af` target-state rehearsal 使用 `/srv/compactfs-xfs/disk4/authority-target-rehearsal-48a04af-r1` 与 race 隔离根，normal/race PASS（0.995/2.338s）；未访问 `/data1`，范围仅同宿主 mTLS lifecycle。见 [当前 rehearsal](authority-hashicorp-target-rehearsal-current-48a04af.md)。
2026-11-30 Receipt-aware seed coverage used isolated authority fixtures under the normal test tree; no `/data1`, user service, cross-host or power-loss claim. The test proves pre-write drift rejection and initializing seed output only. See [seed receipt](authority-hashicorp-seed-conversion-receipt-20261130.md).
2026-11-30 Evidence promotion tests use isolated temporary Authority directories only; no service, `/data1`, cross-host or power-loss claim. They cover completed promotion and initializing-inventory rejection.
2026-11-30 Rollout receipt wiring tests use isolated temporary directories and paired-source negative controls; no `/data1`, service stop, cross-host or power-loss claim. Authority helper owns the real completed receipt promotion fixture.
2026-11-30 Evidence promote CLI parser/negative tests use isolated temp roots; completed-state positive authority fixture remains in `fs/cluster/authority`, with no `/data1`, cross-host or power-loss claim.
2026-11-30 Receipt-gated three-member process regression uses `t.TempDir()` only; normal/race both pass and no `/data1` or user service is touched. Evidence remains same-host loopback/mTLS.

2026-11-30 Per-runtime Authority destination-map parser and rollout validation tests use isolated temporary roots and bounded canonical JSON; no `/data1`, service stop, cross-host or power-loss claim. Publication remains a sequence of no-replace directory operations.

2026-11-30 Runtime-map preflight tests use isolated `t.TempDir()` roots and validate missing member manifest before any lifecycle helper; no service or `/data1` access.

2026-11-30 Quarantine-map parser and per-runtime rollback validation use isolated temporary roots; no `/data1`, service stop, cross-host or power-loss claim. Partial directory rename remains an explicit retry state.

2026-11-30 Native-manifest receipt-binding tests use the existing isolated rollout fixture and no `/data1` or services; the check is canonical metadata only.

2026-11-30 `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` used only `/srv/compactfs-xfs/disk4/authority-target-rehearsal-20261130*`; no `/data1`, service stop or cross-host/power claim.

2026-11-30 TransactBatch lock-scope regression uses isolated package tests only; no `/data1`, service, network or physical-failure claim. No new performance workload was run under the 1M budget.

2026-11-30 Files publication batch size tests use isolated package fixtures/TMPDIR only; no new workload, `/data1`, service, cross-host or power-loss claim.

2026-11-30 Follow-up size-preflight fix was validated with the same isolated disk4 TMPDIRs; no new workload or `/data1` activity.

2026-11-30 Authority netns/veth current-head rerun used only `/srv/compactfs-xfs/disk4/authority-netns-20261130-head-{n,r}`; normal/race passed and owned resources were cleaned. No `/data1`, service stop, cross-host or power-loss claim. See [current record](authority-hashicorp-netns-current-dca71fd3-20261130.md).

2026-11-30 seed quarantine regression used only `/srv/compactfs-xfs/disk4/seed-quarantine-*`; no `/data1`, service stop, network or physical-failure evidence.

2026-11-30 seed rollback CLI tests used isolated temporary roots under disk4 only; no `/data1`, service stop, cross-host or power-loss evidence.
2026-11-30 First-start sidecar normal/race tests use isolated short temporary roots under `/srv/compactfs-xfs/disk4`; no `/data1` content or service is touched. These tests validate canonical evidence and local path durability only, not cross-host networking, physical power loss, or production operator rollout.
The CLI parser negative/positive checks also use isolated test roots; no service is started by the sidecar action or bundle publication.
Bundle normal/race tests likewise use disk4-only temporary roots and validate local canonical evidence, not cross-host or power-loss behavior.
The disk-bound preflight tests only local regular-directory/file binding; they do not claim cross-host or physical-failure behavior.
2026-12-01 Current HEAD `849b8c44` first-start seed/readback E2E ran only under isolated `/srv/compactfs-xfs/disk4` roots with CGO0 normal and CGO1 race; real three-process TCP/mTLS normal/race passed 0.690s/1.914s. No `/data1`, user service, cross-host or power-loss resource was used. See [record](hashicorp-first-start-seed-readback-e2e-20261201.md).
2026-12-06 Auth product netns manifest assembly rerun used `/srv/compactfs-xfs/disk4`, three owned Linux netns/veth links, mTLS, and `/root/compactfs/bin/compactfs` with `CGO_ENABLED=0 GOWORK=off`; it passed. The helper AuthServer gate also passed. No `/data1` content or user service was touched; scope is same-host and empty-cut only. See [record](hashicorp-auth-netns-manifest-assembly-20261206.md).
2026-12-06 Auth product Stop→batch inventory rerun used `/srv/compactfs-xfs/disk4`, three owned Linux netns/veth links, mTLS, and `/root/compactfs/bin/compactfs` with normal and race harnesses; all three completion markers shared one aggregate inventory digest. No `/data1` content or user service was touched; evidence is same-host and empty-cut only. See [record](hashicorp-auth-netns-batch-inventory-20261206.md).
2026-12-06 Meta product netns migration/root-set plus batch-inventory rerun used `/srv/compactfs-xfs/disk4`, three Meta+three Data product processes in owned Linux netns/veth links, mTLS, and `/root/compactfs/bin/compactfs` with normal/race pure-Go harnesses; election/isolation/stale-writer/restart/native-admission/target-stop/inventory passed. No `/data1` or user service was touched; scope is same-host empty-cut only. See [record](hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-06 Meta product Stop→batch inventory used `/srv/compactfs-xfs/disk4`, three owned Linux netns/veth links, three Meta plus three RF3 Data product processes, mTLS, and the pure-Go `compactfs` ELF; normal/race passed with one shared completion digest. No `/data1` or user service was touched; evidence is same-host/empty-cut only. See [record](hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-07 Source commit `ce2a05ca` real network rerun used disk4 and rebuilt ELF SHA-256 `98f69dfd...`; Meta veth/iptables and Auth product netns normal/race all passed. No `/data1`, cross-host, power-loss or formal performance claim. See [record](current-head-netns-census-ce2a05ca-20261207.md).
2026-12-11 rollout target production-address preflight: focused tests use the existing same-host loopback target fixture to prove the new opt-in gate rejects loopback before source actions; no extra privileged fixture was started. This does not add cross-host, DNS-resolution, reachability, power-loss or formal-performance evidence. See [record](migration-rollout-target-production-preflight-20261211.md).

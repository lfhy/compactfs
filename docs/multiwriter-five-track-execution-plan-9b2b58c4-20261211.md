# Multi-Writer 五条线复审与执行计划（HEAD `9b2b58c4`，2026-12-11）

本记录只依据当前源码、`go.mod`、git 历史、验收总表和保留证据，不新增 PASS。
`/data1` 未触碰，未停止或删除任何用户负载。同宿主 loopback、netns/veth/iptables、
systemd、SIGKILL、dm EIO 和缩短 TTL 都不能替代跨物理机、物理掉电、24h 或正式性能
资格。

## 1. 当前复核快照

- HEAD：`9b2b58c4 fix(server): require quorum-confirmed drain preflight`。
- `server drain preflight` 已从 contacted 本地视图升级为唯一候选 leader 上的 fresh
  quorum read；HashiCorp/weighted 共用 `Authority.ViewBarrier`。
- exact-SHA direct/session soak 仍在
  `/srv/compactfs-xfs/disk4/mw-direct-session-soak-sha-20261211` 运行，immutable ELF
  `e85036ae5d491df3faae8993a0bdeb83a6515c1d82d818fc2ed6ccfb6c652a63`。
  规划时约 1746/3000 RUN、1745 PASS、0 FAIL；完成前不得写成 PASS。
- 另一个 worktree `/root/compactfs-authority-engine2` 的 HashiCorp engine 接线已被
  主线吸收并有后续修复；不 cherry-pick 半成品，不在本轮修改该 worktree。

## 2. 五条线状态

| 线 | 当前可证明的 scoped 事实 | 仍差什么 | 下一步 |
|---|---|---|---|
| HashiCorp 生产切换 | engine identity、FSM/snapshot、mTLS peer pin、真实三 voter 选主、leader SIGKILL、生产 supervisor/systemd、审批/审计、证书轮换、serving-drain、netns/iptables 成员变更、离线 migration/reverse 均有真实多进程证据；生产地址和本地 TLS 已有 default-off preflight | 生产默认仍 weighted；跨物理机、物理掉电、K8s/operator、HSM/KMS、远程审计、24h | 先用当前产品 ELF 复验三 voter+RF3 Data、leader SIGKILL 与完整 migration→HashiCorp→started-rollback→reverse 链；再补一个可执行的 production switch 审计包，不凭 loopback 改默认 |
| started-rollback 真实生命周期 | 四/五/六成员 target-stop/proof、control-root 复制、control-only、quarantine、exact End `closed`、post-closed 读写；单条 migration→serving→started-rollback→reverse→weighted 链 | 外部 K8s/operator、跨物理机、物理掉电、24h；原 weighted source 不得隐式恢复 | 复验六成员链与 reverse；新增外部 operator/长时间窗口之前，不重复已闭 loopback 组合 |
| 写路径性能 | adaptive publish-close coalescing 有 K=8 SIGKILL 前缀、reservation ownership 回归和同 ELF off/auto/auto/off A/B；mixed direct+FUSE 有真实 c32 全量读回与 profile；100k 重建另有证据 | cross-Client/FUSE 默认化条件、32+ writer 长尾、100k/1M 写路径矩阵、跨机、掉电、torn write、24h、正式性能 | exact-SHA soak 结束后，先做 direct+FUSE c32 同 ELF off/auto/auto/off 与 profile 对齐；只有具备 crash-prefix、完整回读和同 ELF 收益的候选才可进入默认化评审 |
| RAID/EC 在线故障 | 八布局功能；loop+dm+ext4 单/双成员 EIO、dm-flakey、ENOSPC、重建期真实并发写、清障续跑、100k 重建和逐字节读回；真实 dm-error 下有界 30s selected/independent 持续写与全量读回 | 2–4h 有界长稳态、物理热插拔、短写/撕裂写、控制器或盘缓存掉电、跨机、24h、正式性能 | 有界持续写 harness 已闭 scoped；保留失败现场，下一步只评估 2–4h 窗口是否值得跑，不重复短窗口 |
| direct/session 门禁 | supervisor/fence/provision 换主、重认证、ESTALE、reconnect handover、pending publish leader change、orphan 清空、3000 轮真实进程 soak | exact-SHA 本轮 3000 轮尚未完成；24h、跨机、物理掉电、正式性能 | 只读等待当前 3000/3000；完成后核对 SHA、0 失败、进程/端口/temp cleanup。之后评估 24h 与跨机，不能用另一轮缩短 TTL 代替 |

## 3. 执行顺序

### P0：完成当前 exact-SHA soak

1. 不停止、不修改正在运行的 soak。
2. 等 `soak.log` 达到 3000 RUN/3000 PASS。
3. 核对 immutable ELF SHA、0 FAIL、测试进程退出、owned 子进程/端口/temp 清理。
4. 只有全部满足才更新 direct/session scoped 结论；否则保留失败现场。

### P1：HashiCorp production switch 回归

1. 以 clean 当前 HEAD 构建唯一产品 ELF。
2. 复跑 `TestMetaHashiCorpThreeVoterSupervisorRealProcess`：三 supervised voter +
   三 RF3 Data、leader SIGKILL、same-supervisor restart、replacement leader、旧确认
   字节读回、新写、端口释放。
3. 复跑六成员 started-rollback→reverse→weighted 链；要求 target stop/proof/control
   copy/control-only/quarantine/End `closed`/post-closed cut，以及 stopped HashiCorp
   cut→reverse→weighted serving 和 leader SIGKILL 后读回。
4. 复跑 production preflight 的负例：loopback、错误 TLS pin/SAN/EKU、plan 投票人
   地址漂移均必须在 listener/Authority 前失败。
5. 对 engine open/snapshot/membership 证据做源码级审计，只补真实缺口；不把探索性
   `engine2` 半成品 cherry-pick 到主线。

### P2：started-rollback 外部生命周期

1. 保留 P1 的六成员链作为基线。
2. 只补外部 operator 的 stop/restart 与重启不自动恢复语义；必要时使用真实 systemd
   transient unit，但仍标明同宿主。
3. 跨机、物理掉电和 24h 作为外部阻塞记录，不在测试中伪造成 PASS。

### P3：写路径长尾与默认化门禁

1. soak 结束后跑 direct+FUSE c32 的同 ELF off/auto/auto/off，要求两 lane 重叠、
   全量读回、direct `combined`+`durable_closed`、RF3 内容关联和清理为 0。
2. 使用 stage-finish 对齐的 profile 比较 Meta apply、bbolt Commit/fdatasync、native
   range/WAL、mount 与 Data；不得把重叠累计时间当 wall sum。
3. 任何锁范围或协议融合候选必须同时具备：
   - Authority/Raft/native/FSM 前缀 SIGKILL 重开；
   - lease/fence/CAS、receipts、Sync 和 close 边界不变；
   - 同 ELF 对照 A/B 与完整读回；
   - 失败即回退，不保留 dead config。

### P4：RAID/EC 在线故障持续写

1. 基于现有真实 loop+dm+ext4 EIO harness，保留 single/dual member fault 和清障续跑。
2. 在线故障后启动有界持续写：周期性 selected/independent 写与抽样读回，重建期间
   记录失败关闭、成功提交和无孤儿 record。
3. `TestArrayRebuildDMErrorSustainedOnlineWrites` 已用 exact binary 跑完 raid10/EC
   30s 窗口并恢复同一 state directory 到 complete；短窗口 harness 和时序闭 scoped。
4. 下一步只评估 2–4h 有界窗口是否值得跑，不重复 5s/30s 短窗口。物理热插拔、
   短写/撕裂写、缓存掉电、跨机和 24h 仍为 OPEN。

### P5：direct/session 24h/跨机

1. 当前 3000 轮 exact-SHA soak 完成后，再决定是否启动更长窗口。
2. 不具备跨机资源时，只能记录外部阻塞；不得把 loopback 多进程写成跨机。
3. 24h 结论必须包含实际墙钟、存活进程/端口/temp、失败计数和 ELF SHA。

## 4. 每步验收门禁

每个独立功能一个 commit，提交前至少执行：

```sh
gofmt -w <changed-go-files>
CGO_ENABLED=0 GOWORK=off go test <affected-packages> -count=1
CGO_ENABLED=0 GOWORK=off go test ./... -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
git diff --check
```

并发、生命周期或取消路径另跑：

```sh
CGO_ENABLED=1 GOWORK=off go test -race <affected-packages> -count=1
```

必须同步更新根及受维护目录 `AGENTS.md`、`codemap/`、`.agents/note/` 和
`docs/multiwriter-acceptance-matrix.md`。测试失败先修复并保留失败日志，不删除测试。

## 5. 明确未闭合

- 跨物理机网络、真实交换机/防火墙、跨 host 时钟差异；
- 物理掉电、torn write、控制器或盘缓存掉电；
- 24h 连续运行；
- Kubernetes/operator、HSM/KMS、远程不可抵赖审计；
- 生产默认从 weighted 切到 HashiCorp 的外部决策与演练；
- 正式性能资格、100k/1M 写路径矩阵和 2–4h RAID/EC 长稳态。

这些项目不能用当前 loopback、SIGKILL、netns、systemd 或 dm EIO 证据替代。

## 6. 源码与证据入口

- 当前 rollout 契约：`docs/authority-production-rollout-contract-20261210.md`
- 五条线基线复审：`docs/multiwriter-five-track-review-466d05fd-20261211.md`
- 验收总表：`docs/multiwriter-acceptance-matrix.md`
- 实际验证环境：`docs/multiwriter-environment.md`
- 交接笔记：`.agents/note/CURRENT.md`、`NEXT.md`、`ISSUES.md`
- 本轮 quorum preflight：`docs/serving-drain-quorum-preflight-20261211.md`

## 7. 执行状态更新（2026-12-11）

- P0 已闭合 scoped：source `1f76fdbb` 的 exact product ELF
  `e85036ae...` 完成 3000/3000 direct/session rounds，`7678.222s`，0 FAIL；
  结论只绑定该 ELF，当前 HEAD、24h、跨机与物理掉电仍 OPEN。
- P1 已用 `3679f31d` exact product/test ELF 复验三-voter supervised leader
  SIGKILL 和六成员 started-rollback→reverse；结果见
  `docs/hashicorp-started-rollback-current-head-3679f31d-20261211.md`。
- P2 已新增 control-only leader 在 `quarantine_partial` 与 End 之间的真实
  SIGKILL、五-voter 接替、同根重启和全成员 applied-cut 收敛门禁；同宿主边界
  不变。`-count=3` 为 3/3 PASS（package 66.065s），focused race 为 57.25s，
  均继续到 End `closed` 和 reverse，见
  `docs/started-rollback-control-leader-failover-20261211.md`。
- P3 的 direct+FUSE c32 current-HEAD A/B 已闭合 scoped：clean `b1faa1e3` 单
  ELF 四格 off/auto/auto/off 全部 0 failure、全量读回、direct 全
  `durable_closed`、lane overlap、RF3 20k 与 clean teardown；paired wall
  `-16.411%`、stage `+19.634%`。默认仍 off，stage-finish profile、
  100k/1M、跨机与正式性能仍 OPEN。见
  `docs/writepath-mixed-c32-current-head-b1faa1e3-20261211.md`。
- P4/P5 的正式性能、2–4h RAID/EC、24h 和跨机仍待执行或外部资源。

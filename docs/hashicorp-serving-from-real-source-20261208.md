# 真实 captured source 的 HashiCorp serving/release（2026-12-08）

## 范围

在 `TestMetaMigrationSourceCaptureProcesses` 已完成「真实三 weighted Meta + 三 RF3 Data
source capture → conversion receipt → 三成员 held HashiCorp target → 真实 activation」
的基础上，本步继续到真实 serving：

1. activation 完成后，用 `HashiCorpInitializationTransitionSpec` 对同一条真实三进程
   HashiCorp target 运行 `CollectHashiCorpInitializationTransition`：leader 前后
   sandwich capture、三个成员的 local capture、seed inventory、activation hold/release、
   restore sidecar/bundle、Complete 与 engine identity/bootstrap state；
2. 六个 negative case（missing endpoint、unknown member-map、swapped real followers、
   record/byte limit、wrong original source）在真实 RPC 上被拒绝，且不留下 proof/plan/
   intent/grant；
3. 对验证过的 whole proof 运行
   `PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition` 持久化 plan，
   再由 `ResumeHashiCorpFirstStartServingRelease` 发布逐成员 serving authorization；
4. 真实 leader 进入 `Active=true, Ready=true` 且 `/healthz` 200；
5. 通过 direct client（RF3 Data route）读回 source capture 前写入的 namespace entry
   `before-source-capture`（inode 2，size 8192），并写入/读回 post-cut 文件
   `after-cut-target.bin`（4096 bytes）。

## 实测

- 环境：单宿主 AlmaLinux 10.2 / linux-amd64，Go 1.26，
  `CGO_ENABLED=0 GOWORK=off`；隔离根
  `/srv/compactfs-xfs/disk2/mw-run-20261208/meta-source-capture-2330495938`。
- 产品 ELF：`bin/compactfs` SHA-256
  `38b31b348427c2140e4824e40f690c4cc63ccaccf3142650626227181d985142`。
- `-count=2` 连续 PASS：8.41s、8.65s（whole collector `attempts=1`，无重试码）。
- served leader `target-meta-2`，term 2；三 target Meta + 三 target Data 均为真实
  `compactfs` 子进程。
- whole proof SHA-256
  `6066a5c858c43d4024053b9bcf692e6623ce5e7adb03e7185b42ae2c23485e6f`；
  serving release plan SHA-256
  `8de0492c26d5209bcb6cd971964fc3379fd524950d255ac9ea08221aee4f8e82`。
- pre-cut namespace entry：`before-source-capture`，inode `2`，size `8192`；
  post-cut `after-cut-target.bin` 写入并读回一致。
- activation hold SHA-256 `4605becc…`；activation 完成后 business/health 仍处于
  held，直到 serving release 后才放行。

## 本次发现

- target Data 的 40ms heartbeat 是真实的 leader barrier；member capture 要求
  `last==commit==applied` 的稳定 frontier，运行中的 target 几乎无法满足
  （观察到的 frontier 一直是 `last=commit+1`，20s/75s 都超时）。
- 只 SIGSTOP 本 fixture 自己的 Data 子进程还不够：暂停瞬间已排到 leader 的若干
  heartbeat 请求仍会被排序并 apply（本机实测约 +4 条，namespace 17→22）。必须先
  暂停，再等到 `last==commit==applied` 连续 250ms 不变，才固定 whole capture 的
  leader cut。
- whole collector 的 leader capture 本身不会推进 capture cut：negative case +
  final capture 前后 cut 保持同一值（`attempts=1`）。
- capture 结束后恢复 Data 子进程，再执行 serving release；serving authorization
  不要求 quiesced frontier，业务请求在 release 后正常放行。
- 该 quiesce 是测试显式窗口（`pauseMetaMemberCaptureData`），不是产品 drain API，
  也不是忙集群下的可用性资格；`20s` 正超时足够（实际收集 <1s）。

## 仍未闭合

- serving leader SIGKILL、替代选主、旧 writer/handle 拒绝、被 kill 成员重启追赶；
- 真实 weighted source 的 operator drain；
- started-rollback 绑定真实 receipt/target 的 crash-at-commit 与 End 后 serving；
- 跨物理机、物理掉电、正式性能。

同宿主 loopback 证据不构成跨机、掉电或正式性能资格。

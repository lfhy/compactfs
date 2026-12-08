# 真实 captured source 的 HashiCorp activation（2026-12-08）

## 范围

在 `TestMetaMigrationSourceCaptureProcesses` 已能从真实三 weighted Meta + 三 RF3 Data
的 capture/receipt 启动三成员 held HashiCorp target 之后，本步继续：

1. 启动三个 target Data 进程（空数据目录），让 activation 的 Data 成员门禁满足；
2. 由 `PrepareHashiCorpFirstStartActivationTransition` 在 held target 的稳定状态上
   收集 activation transition intent：
   - 真实 conversion receipt、seed inventory、restore bundle；
   - 三成员 activation hold、restore sidecar、serving hold、engine identity、
     bootstrap state；
   - 固定 `ReleaseAt = hold.CreatedAt` 的 completion inventory；
3. 由 `ResumeHashiCorpFirstStartActivationTransition` 发布逐成员 conversion evidence
   与 activation release；
4. 等待真实三进程 HashiCorp Meta 完成 activation：leader 写出
   `hashicorp-first-start-activation-complete.json`，三节点达到
   `Active=true, Ready=true`；
5. activation 完成后再次断言业务仍被 serving hold 拒绝（`Meta first-start serving
   authorization unavailable`），health 仍 503。

本步仍没有 serving authorization、没有 post-cut 写入、没有 leader SIGKILL。

## 实测

- 环境：单宿主 AlmaLinux 10.2 / linux-amd64，Go 1.26，`CGO_ENABLED=0 GOWORK=off`；
  隔离根 `/srv/compactfs-xfs/disk2/mw-act-tHlkeWag/meta-source-capture-1804228930`。
- 产品 ELF：`bin/compactfs` SHA-256
  `0f6ae3189f3e2560651a1c516fa9c2794e97a8f1886365d943d86cb36fd3771f`。
- PASS 7.56s。
- target leader `target-meta-2`，term 2；activation 前后 leader 不变。
- activation hold SHA-256
  `9abaa335239bbc7f0d96a7b450d73b22ba9c1fe84a35de134d34ef35925dbd00`；
  native preview/fence ID `7711c07c25349814859114e0383acfb2`。
- leader 目录含 `hashicorp-first-start-activation-attempt.json` 与
  `hashicorp-first-start-activation-complete.json`；三个 target Meta 状态均为
  `Active=true, Ready=true`，`Activation` 非零。
- activation 完成后 `assertMetaFirstStartServingHeld` 仍通过：业务 RPC 返回
  `CodeUnavailable`/`Meta first-start serving authorization unavailable`，
  `/healthz` 与 Data 代理路径仍 503。

## 本次发现

- activation callback 要求已注册的 Data 成员数达到 RF 门禁；只启动三个 target Meta
  时 activation 会一直停在 `Active=false`。启动三个 target Data 后 activation 正常完成。
- `waitMetaFirstStartServingLeader` 的 `previousTerm` 必须允许当前 term 内的
  activation 状态转换；传当前 term 会错误等待下一次选举。改为 0 后通过。
- transition 的 completion inventory 在 held target 上按 `hold.CreatedAt` 收集；此时
  没有业务写入，Raft 状态只含启动/选主结果。

## 仍未闭合

- serving release plan / authorization（当前业务仍 held）；
- pre-cut namespace 读回与 post-cut 写入；
- leader SIGKILL、替代选主、旧 writer 拒绝；
- 真实 serving weighted source 的 operator drain；
- 跨物理机、物理掉电、正式性能。

同宿主 loopback 证据不构成跨机、掉电或正式性能资格。


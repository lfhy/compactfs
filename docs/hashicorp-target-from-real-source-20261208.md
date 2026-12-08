# 真实 captured source 启动 held HashiCorp target（2026-12-08）

## 范围

`TestMetaMigrationSourceCaptureProcesses` 在已有的真实三进程 weighted source
capture、live native-preview fence、停止后离线 Authority/native plan 和 conversion
receipt 之后，继续消费同一份真实产物：

1. `PrepareHashiCorpAuthorityRootSet` 从 capture/state 物化三个 target Authority 根；
2. `PrepareHashiCorpAuthoritySeed` 以 conversion receipt、source fence、membership 和
   seed inventory 生成每个成员的 HashiCorp seed；
3. 为三个成员分别构造并发布 first-start restore sidecar 与 aggregate bundle；
4. 发布 activation hold 与 serving hold，三份 native root 通过
   `ExecuteNativeMigration` 从真实 native plan 物化；
5. 启动三个真实 `compactfs meta` 子进程，consensus engine 为
   `hashicorp-raft`，带三成员静态配置、mTLS CA/证书/私钥与 peer pin；
6. 等待唯一 leader，断言 target 处于 held：业务 RPC 与 health 都不获得 serving，
   activation hold digest 与已发布文件一致。

本测试没有执行 activation transition、activation complete、release，也没有启动
target Data 进程，因此它不是可服务集群，更不是生产切换完成。

## 实测

- 环境：单宿主 AlmaLinux 10.2 / linux-amd64，Go 1.26，`CGO_ENABLED=0 GOWORK=off`；
  隔离根 `/srv/compactfs-xfs/disk2/mw-target-zSKpmN7W/meta-source-capture-2165613825`。
- 产品 ELF：`bin/compactfs` SHA-256
  `0f6ae3189f3e2560651a1c516fa9c2794e97a8f1886365d943d86cb36fd3771f`。
- PASS 7.68s。target leader `target-meta-1`，term 2，`target_held=true`。
- native preview/fence ID（本次运行）`140a7cb2da1aae55e2ca39c565665548`；
  conversion receipt SHA-256
  `b76d31b4279d72e545bb11cc87b05d900901e0569e01c5a960b3fa33a576a185`；
  target digest `ffa802e84eab76d6b42d0020d25ca819089905a897bc2ff648c45b87591e6198`；
  activation hold SHA-256
  `25d882e239a2858f42e6eab58eb8e2fe61b809cfc2e4366626f8536092e1652a`。
- 每次运行都会重新生成 fence/receipt/target 身份，因此不同 PASS 的 digest 不可混用；
  证据以对应运行根内的 `runtime.json` 为准。

## 装配中发现并修正的两个边界

- target Meta 的 Authority `NodeID` 必须保持 `meta`，三个目标成员只能通过不同的
  `ReplicaID` 区分；把 `NodeID` 改成成员名会让 seed/first-start 身份校验失败。
- 停止源进程后重跑离线 Authority plan 必须复用 capture 的精确 `CreatedAt`，否则
  manifest 与 capture 不一致。测试现在先从 `fresh.Authority.CreatedAt` 解析时间。

## 本次覆盖

- 真实三进程 target 能从真实 captured source 的 seed/restore/hold 启动；
- 三成员 HashiCorp 静态配置 + mTLS 在真实进程内选主（term 2）；
- held 状态对业务 RPC 与 health 都不可服务；
- activation hold digest 与发布文件一致；
- 失败装配（NodeID、CreatedAt）由测试断言而非放宽生产校验解决。

## 仍未闭合

- activation transition / activation complete / release 与 serving；
- 三个 target Data 进程、pre-cut namespace marker 读回、post-cut 写入；
- 单 leader 下的 leader SIGKILL、替代选主、旧 writer 拒绝；
- 真实 serving weighted source 的 operator drain（当前 source 是测试装配的真实进程）；
- 多成员离线 `migration-authority prepare/rollback` 完整演练；
- 跨物理机、物理掉电、正式性能资格。

同宿主 loopback 证据不得冒充跨机、掉电或正式性能结论。


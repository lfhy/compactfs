# 真实 serving HashiCorp target 的 leader SIGKILL（2026-12-08）

## 范围

在 `TestMetaMigrationSourceCaptureProcesses` 已完成真实 serving（whole proof →
verified release plan → 逐成员 authorization → pre-cut 读回 / post-cut 写）之后，
本步在同一个真实三进程 target 上执行：

1. 在 served leader 上建立一个 paused writer：真实租约记录、真实 handle、
   已 `direct.prepare` 上传 RF3 object 并 `direct.publish`，但**不 commit**；
2. 对该 leader 的真实产品进程发 `SIGKILL`（不是父进程 EOF 的优雅 stop），
   断言进程以信号退出且三个监听端口已释放；
3. 等待替代 leader（更高 term）并通过 `/healthz`；
4. 替代 leader 的真实 FenceAll 在旧 token 到期前推进 writerlease fence
   （本机实测 fence 2 → 3、epoch 前进），旧租约列表为空；
5. 旧 session/handle 打到替代 leader：`direct.begin`、`direct.commit`、
   `direct.publish_commit` 全部 `EBADF`；旧 published object 不能提交；
6. 替代 leader 为新 session 发新 handle 并成功 commit；namespace 映射不变；
7. 重启被 SIGKILL 的成员，等待其追赶到同一 leader/term，再用新 client
   读回 pre-cut `before-source-capture`、post-cut `after-cut-target.bin`
   与 failover 后的 writer 文件。

## 实测

- 环境：单宿主 AlmaLinux 10.2 / linux-amd64，Go 1.26，
  `CGO_ENABLED=0 GOWORK=off`；隔离根
  `/srv/compactfs-xfs/disk2/mw-run-20261208/meta-source-capture-2380074580`。
- 产品 ELF：`bin/compactfs` SHA-256
  `38b31b348427c2140e4824e40f690c4cc63ccaccf3142650626227181d985142`。
- PASS 11.18s；随后 `-count=2` 两次连续 PASS（合计 22.005s）。
- served leader `target-meta-1`，term 2；`SIGKILL` 后替代 leader
  `target-meta-2`，term 3；被 kill 成员重启后集群仍在 `target-meta-2` term 3。
- whole proof SHA-256
  `262d00723c6442277b61b6d497559d256c7770b75ec0035d08e3f54b54948466`；
  serving release plan SHA-256
  `37fc23aae29f54b6219fab0f211e5e889f6f052270eb7bfe28f97ac80d00b642`。
- paused writer：inode 5，range 0–4096，旧 fence 2；替代 fence 3，旧 token
  在过期前被完整 fence；旧 session 的 begin/commit/publish_commit 均为
  `EBADF`，leases=0。
- 恢复后读回：pre-cut inode 2 / size 8192、`after-cut-target.bin` 4096 bytes、
  failover writer 文件为替代 commit 的 4096 bytes。
- evidence：`paused-writer-before.json`、`paused-writer-after-activation.json`、
  `paused-writer-replacement.json`、`old-session-fenced.json`。

## 本次发现

- 旧 session 探测必须在替代 commit 之前执行：`assertOldSessionFenced` 断言
  namespace 仍是 baseline 映射，而 `assertReplacement` 会写入新的替代内容；
  两步顺序错了会像真实缺陷一样报 content mismatch。
- `SIGKILL` 必须直接对本 fixture 的 helper 产品进程发信号，并等待
  `signal: killed` 退出、逐个端口重新监听成功；父进程 EOF 的 `stop` 是优雅
  路径，不能当作掉电/崩溃证据。

## 仍未闭合

- 跨物理机网络分区、物理掉电、正式性能；
- 真实 weighted source 的 operator drain；
- 被 kill 期间 Data 成员同时故障、RAID/EC 重建窗口写入；
- started-rollback 绑定该真实 receipt/target。

本记录仅为同宿主 loopback 机制证据，不构成跨机、掉电或正式性能资格。

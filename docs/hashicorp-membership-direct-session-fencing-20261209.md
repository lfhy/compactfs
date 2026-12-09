# 动态成员后的 direct/session fencing 产品门禁（2026-12-09）

本记录只扩展真实验收，不新增生产代码。目标是把两个此前分开的 scoped 能力组合起来：
HashiCorp 计划内 AddVoter（4 voters）之后，真实 direct/session writer 在 leader
`SIGKILL` 和 replacement leader 代际推进时必须被 fencing，而不是依赖 TTL 或进程内锁。

## 组合场景

沿用 `TestMetaHashiCorpMembershipRealProcess` 的真实产品 ELF、四 Meta 进程、三 RF3
Data 进程和 mTLS：

1. plan r1 bootstrap 三 voter，meta-4 join-existing；leader `authority.membership.add`
   把 meta-4 提交为第四 voter，读回 4 voters；
2. 通过产品 `direct.begin`/`direct.prepare`/`direct.publish_commit` 的测试客户端，在
   当前 leader 上持有一个真实 writerlease：inode 已提交 baseline，4096-byte RF3 object
   已发布但 namespace mapping 未提交；旧 token 未过期（Fence=1/Epoch=6）；
3. `SIGKILL` 当前 leader；四个 voter 中的存活三 voter 选出 replacement leader；
4. 用旧 session/handle 向 replacement 发送 `direct.begin`、`direct.commit`、
   `direct.publish_commit`：三者均为 `EBADF`；旧 lease 列表为空；
5. replacement 先为同一 inode/range 发放更高 Fence=2 的新 writer，旧计划
   `direct.commit` 返回 `ESTALE`，旧 namespace mapping 仍为 baseline，新 mapping 写读
   校验通过；
6. 重启旧 leader，等待其追平 replacement applied cut；随后继续在线安装 plan r2、
   RemoveServer meta-3，并在 3-voter 集合上再 `SIGKILL` 一次 leader、写读和旧 leader
   追平。

## 实测

产品 ELF SHA-256
`534a98d4f3e79f40d741a96fbaa06b107c93d58e263e17dafb86ac1d1bb16044`。

- 单次：`PASS 7.48s`，root
  `/srv/compactfs-xfs/disk4/mw-membership-direct-mJTzXF/compactfs-hashicorp-membership-3566006033`。
  该次旧 leader 为 meta-2，replacement 为 meta-4；旧 begin/commit/publish_commit 均
  `bad file descriptor`，replacement fence 1→2，旧 commit `ESTALE`，映射读回一致。
- `-count=3`：root
  `/srv/compactfs-xfs/disk4/mw-membership-direct3-uccpcA/`，三次
  `PASS 7.77s / 9.49s / 7.40s`（包总计 24.680s）；每次都在 4-voter 配置下完成
  direct/session fencing，再在线安装 plan r2、移除 meta-3、二次 leader SIGKILL 和
  旧 leader 追平。

## 边界

同宿主 loopback 的真实进程/RPC/SIGKILL 证据，不是跨物理机、物理掉电、24h retention、
生产 supervisor、双人审批或正式性能资格。旧 session 的断言仍以 `direct.begin` 的精确
`EBADF` 为主，commit/publish_commit 为非 nil 错误（日志为 EBADF）；replacement 的
`ESTALE` 与 mapping readback 是强断言。动态成员后的 24h retention 与跨机组合仍 OPEN。


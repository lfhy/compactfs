# HashiCorp transport incarnation binding（2026-12-04）

`CPFS-RFT1` hello 已携带 Authority `incarnation`，但此前 `verifyPeer` 只拒绝空值，未要求远端与本地 generation 完全相同。同一 CA、cluster、group、epoch、静态成员和证书 pin 下，错误 generation 因而可能先建立 Raft 连接，随后才在 Authority FSM 以 `ErrDiverged` 失败。

本步在 TLS 握手后的身份校验中增加 `hello.Incarnation == s.incarnation`。不匹配在任何 Raft payload 交付前返回 `ErrTransportIdentity`；入站连接继续由 Accept 丢弃，其他连接不受影响。hello 格式、证书 pin、cluster/group/generation/epoch、Lease/Fencing、WAL、卷格式和确认边界均未改变。

验证覆盖：

- 真实 socket/TLS listener：foreign incarnation 负控被拒绝，匹配成员仍接受。
- Linux 三独立进程、真实 TCP/mTLS：两个 voter 使用 `inc-1` 形成多数派并提交；第三节点使用 `inc-foreign`，保持无 leader，不能加入该 Raft 组。
- 原三进程 mTLS 选主、提交、leader `SIGKILL`、重选和同 CA 非成员拒绝回归继续通过。

本步仍是同宿主真实进程证据；没有把它扩展为跨物理机、网络分区、证书轮换/吊销、物理掉电或生产默认 HashiCorp engine 切换资格。

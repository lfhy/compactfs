# Weighted Raft 跨物理机验证

2026-11-09 使用 `scripts/verify-weighted-cluster.py` 在两台物理机验证新的 Meta 共识、网关转发和自动恢复。主机为 `192.168.68.254` 与 SSH 控制的 `root@192.168.41.100`。所有目录均为本次新建；没有改防火墙、宿主网络、已有挂载或卷。

拓扑是本机两个 Meta、远端一个 Meta，各权重 1，选举 priority 分别为 120/100/80；独立 Auth 使用默认单成员 Raft。本机与远端各有一个 Gateway，初始 RF3 是两个本机 Data 加一个远端 Data，随后加入本机备用 Data。Auth 单成员不提供容错；本次不把它称为三副本 Auth 验证。

只有 Gateway 监听 NIC 地址，Meta/Auth/Data 均监听各自主机的 `127.0.0.1`。Meta 的三个成员地址全部使用 `/v1/services/meta/{physicalID}` 网关路径。HMAC WebSocket 复制与 HTTP bulk 都经过服务 owner Gateway；SSH 仅部署和控制进程，没有建立数据隧道。原始报告保留自有 Gateway PID 的 `/proc` TCP 连接，包含两台 NIC 的实际连接。

真实 SDK 客户端以 `DataRoute=proxy` 操作远端卷，每步使用新会话。数据是固定种子生成的 4 MiB 不可压缩内容，raw codec、1 MiB chunk；禁用应用读缓存、预读和 raw 写回，保留宿主 page cache。Write 确认 RF3 对象与 Meta 多数权重提交，再执行 backend Sync。第二个文件复用同一份内容，因此四个对象去重共享；这是功能回归，不计算链路峰值吞吐。

已通过的边界：

- 初始写入、完整读回及签名协议通过；公网侧无需暴露 Meta/Auth/Data 端口。
- SIGKILL 实际 Meta 主节点后自动选出新主，新会话能读取已确认内容并写入新文件；没有外部 fencing/provision 命令，没有自动重放失败的修改。
- 停止远端 Meta，确认一次性 bootstrap 已消耗，只删除其自有 runtime 目录；空 native DB、WAL 和 Raft hard state 从剩余 quorum 恢复，之后两个文件完整读回。
- SIGKILL 一个本机 Data、启动备用 Data 后，后台修复完成。停止一个已应用的 Meta 并只读检查 placement：四个对象各有三个不同副本，包含备用节点且不再引用故障节点；两个文件再次完整读回。
- 所有本次进程完成清理，无 cleanup error；保留独立目录和日志供核查。

验证二进制 BLAKE2b：

```text
7b6e5bb8afd7cc0e2aa26399e54c7df3492a33992f876b68e7bc7a7a047f8a150ace2a1b6f3c2daed1961a97335610b1629b49504d66b538c7d9395d5e314e52
```

该二进制包含正常 Commit/Apply 水位短暂不一致时保持 runtime 的修复，以及角色/term 改变时即时登记、稳定时每三秒续租的网关更新。完整报告与日志在 `/data1/cpfs-weighted-crosshost-20261109.json` 和同名 `.log`；早期尝试以 `-attempt1` 等独立文件保留，包括入口尚未收敛时的初始化失败，没有改写成成功。

复现时先在新目录构建纯 Go 二进制，再运行：

```bash
python3 scripts/verify-weighted-cluster.py \
  --binary /path/to/owned/compactfs \
  --remote-host root@192.168.41.100 \
  --local-address 192.168.68.254 \
  --report /data1/owned-weighted-report.json
```

脚本只管理自己的进程和新目录；远端进程由 stdin EOF 监督器回收，主动信号前核对 PID 的可执行文件与目录。客户端等到实际文件服务 health 和网关新角色/term 收敛后开始新操作。此记录覆盖真实机器故障与重建，没有把单机 HTTP 模拟、FUSE 缓存或不等权投票单元测试混称为本次跨机结果。


## 第二轮源码复验

2026-11-09 15:43:15–15:44:05 UTC 使用当轮生产源码重新构建并完整复跑同一两物理机流程。构建前后全部非测试 Go 文件及 `go.mod/go.sum` 的文件清单与内容哈希一致；清单保存在 `/data1/compactfs-weighted-final-build-4g3exn8w/source-before.json` 和 `source-after.json`。该构建包含当前 term 内提交校验和未封存离线恢复批次拒启检查。

本轮初始主为 Meta 1，SIGKILL 后由 Meta 2 自动接任。远端 Meta 空盘恢复、两个文件完整读回、Data 故障后备用修复均通过；停机副本中四个 placement 对象分别保持三个不同的健康副本，且排除故障 Data。所有自有进程清理完成，没有 cleanup error。Auth 仍为单成员，本轮没有扩大其容错验证范围。

当轮源码清单 BLAKE2b（按路径排序的非测试 Go 文件、`go.mod/go.sum` 内容哈希映射，以紧凑 JSON 编码后计算）：

```text
d5ff397b3e29035413c2760623f7d49cb02950bb21fc415b495deec3c1d5cda4a11e664f497da6991f0d835efe6bef08db7f4f1666421709f56141a0c6c6fc14
```

当轮二进制 BLAKE2b：

```text
3683da364ab1bc41a08fec1feb2c4307896d23b4d097dd02df2f718ca2b60fc825fb550c8e1acef213dc514617070d2a20594e3b0867f01d0a55bba591908b14
```

构建二进制为 `/data1/compactfs-weighted-final-build-4g3exn8w/compactfs`，本轮报告和日志分别是 `/data1/cpfs-weighted-crosshost-20261109-final-attempt2.json`、`/data1/cpfs-weighted-crosshost-20261109-final-attempt2.log`，服务日志位于 `/data1/cpfs-weighted-crosshost-5cddm9rr`，远端自有目录为 `/root/cpfs-weighted-crosshost-FFK2rK5k`。报告包含构建信息、源码清单哈希、二进制/runner 哈希及两台 Gateway 的实际 NIC TCP 连接。

上一轮成功复验保留在 `cpfs-weighted-crosshost-20261109-final-attempt1.json/log`；更早结果保持原路径。以上耗时只用于复现功能顺序，不换算持续带宽或峰值吞吐。


## 最终复验与部分丢盘恢复

2026-11-09 15:52:18–15:53:11 UTC 完整复跑新增部分丢盘步骤的 runner。初始 Meta 1 故障后 Meta 2 自动接任，远端 Meta 全盘丢失重建、RF3 备用修复和全部读回再次通过。另在远端全盘恢复后停止其自有进程，仅删除 `authority` 目录，保留 `namespace.db`、`placement.db` 及其持久 marker；删除前后两库 BLAKE2b 完全一致。重启先取回 quorum 证明与完整共识历史，再验证保留的 native 水位，两个文件完整读回通过。

最终构建包含 partial-loss 恢复水位检查、启动后状态机注册约束、当前 term 内提交校验及未封存离线批次拒启。构建前、构建后和回归后的全部生产源码清单一致；本轮仍使用单成员 Auth，不扩展为 Auth 跨机容错或跨机离线灾备证明。所有本次进程清理完成，无 cleanup error。

最终源码清单 BLAKE2b（范围和计算方式同上）：

```text
82a931b46e0882280a8ab290fb768c9e50ad11a8613c3070789199e3a23c552b13883b88b5f43df1313f0c813c7c264e73fa485173e2f190e62cae486ab3abb0
```

最终二进制 BLAKE2b：

```text
3ba205a5f05479a9152df841cdd04c6f1d5b9a26626a3e825c450103863e29362a5687d604d089fdd7d7b358486191225a5a5b0502ffdf8b4a93cd5d43d3f602
```

二进制和前后源码 manifest 位于 `/data1/compactfs-weighted-final-build-4utubifs/`。最终报告为 `/data1/cpfs-weighted-crosshost-20261109-final.json`，同名 `.log` 保存执行日志；服务日志在 `/data1/cpfs-weighted-crosshost-wn5onr8i`，远端自有目录为 `/root/cpfs-weighted-crosshost-OcAko0nX`。报告保存 native 保留校验、完整 runner 哈希、构建信息和 NIC TCP 证据；前两轮成功复验各自保留为 `-final-attempt1`、`-final-attempt2`，没有覆盖原始结果。

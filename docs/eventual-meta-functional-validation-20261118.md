# Eventual Meta 多节点功能回归（2026-11-18）

本轮双副本、两物理机 Gateway、双 FUSE 和错误身份/ACK 门禁均通过。
没有发现需要修改运行时的问题；新增一项 native/bbolt 双副本回归，防止快副本的 ACK
导致慢副本需要的共享日志被提前回收。[精简证据 JSON](eventual-meta-functional-validation-20261118.json)
记录原始报告、源码/二进制/日志 hash、状态与校验结果。与
[前一轮性能基准](eventual-meta-performance-20261118.md)分别记录。

产品源码为干净 `00634d89f46dc93e9a40171a70b4b017f3d8c5ec`，
Go 1.26.0、`CGO_ENABLED=0 GOWORK=off`，build info 确认 `vcs.modified=false`。
两组实机使用同一 ELF，SHA256：
`8450cd1e87505fe4853d159505a617430a3889b2e7018085bff693f5fb2211b3`。
本提交只增加测试和记录，没有更新生产二进制、配置、crontab 或现有 `/cpfs` 挂载。

## 一 Home、双复制副本

新增 [eventual_multipeer_test.go](../fs/replica/eventual_multipeer_test.go)，
同一个 Home 经两条独立真实 HMAC WebSocket 向 A/B 投递，分别使用 native、bbolt。

| 阶段 | A ACK | B ACK | 结果 |
|---|---:|---:|---|
| B 无服务监听，Home 完成三笔持久写 | 3 | 0 | 完整 peer 集合拒绝提前 Prune，三条事件完整保留 |
| B 上线并追平 | 3 | 3 | 业务 KV 全等，允许回收，Bytes=0 |
| 停发送器与 RPC，关闭并重开三个数据库 | 3 | 3 | 业务值、删除结果、独立 ACK 与 position 均持久保留 |
| 新连接继续 S+1 | 4 | 4 | 新增/覆盖/删除正确，完整 peer 集合回收后 Bytes=0 |

本地提交使用独立 context，B 的后台发送器在重试期间不会进入 Home 的网络确认边界。
测试结束按 sender → RPC → receiver → engine 关闭并等待 goroutine 退出。
专项普通 20 轮、race 5 轮通过；完整 `fs/replica` 普通、race、vet 均通过并保存日志。
新增测试基于上述产品 revision，文件 SHA256 为
`8b92601c5c6238d00cf350d86e611402e65ade561c6476a04d10e5833bb3f6e6`。

## 两台物理机与 Gateway

原始目录：`/data1/compactfs-eventual-functional-20261118-wbs7Z5`；
远端目录：`/root/compactfs-eventual-crosshost-kht_52ik`。
使用 [verify-eventual-cluster.py](../scripts/verify-eventual-cluster.py)：
本机 `192.168.68.254` 上的 Home/3 Data 监听 loopback，远端 `192.168.41.100:18401`
的 Gateway 将固定 follower 路由转发至 `127.0.0.1:18402`。复制走真实 NIC HTTP/WS，
SSH 只部署和管理自有进程；socket 归属另行核对。

- 副本首次离线和 SIGKILL 后，Home 仍完成拓扑修改与 RF3 backend 文件提交；同库重启追平。
- ACK/head/trim=118、积压清零后，正常停止目标并保留旧库，用空路径启动。
  不产生新 Home 修改，空闲发送器仍自动重建 S=118。
- 镜像为 60 records、4,292 bytes；停机重开的 receipt 与 HMAC 固定路由返回的精确 Info 相同。
- 再写入后续增量，最终源 ACK=head=trim=156、Bytes=0、pending=false；目标 cursor=156，
  receipt 仍为 S=118，后续 tail 未被重装覆盖。
- 四阶段共 16 个 1MiB 文件全部通过 CRC32C 和完整字节读回，包含 rename、hardlink/unlink、
  目录改名及非 UTF8 xattr。strict 客户端拒绝 eventual Home，默认 Gateway 入口不选择 follower。

正常停止后，排除明确列名的复制控制桶，完整原始业务 `(bucket,key,value)` 摘要一致：
`e3d6813d6d9534d41b72f0258e51084a2567eea6196fa0e28476d01c2a4d1198`。
共 78 records，21 inodes、20 dentries、16 chunks、16 xattrs，orphans=0。

独立只读后验检查确认 4 个本地、8 个远端进程代和 8 个 SSH controller 均退出；
两机测试端口无 IPv4/IPv6 监听，无自有进程/监督器或 spool 残留，`/cpfs` mountinfo 逐字不变。
只移除了本轮创建的干净源码 worktree，二进制、原始 runner、数据库、凭据与报告均保留。

## 双 FUSE 客户端

正式目录：`/data1/compactfs-eventual-snapshot-fuse-i15sbhtz`。
同机 native Home、3 Data、复制专用副本和两个标准 FUSE 挂载；raw、64KiB chunk、
backend fsync、无 staging/解码缓存/read-ahead、元数据 TTL=1s，保留宿主页缓存。
数据实际走 `proxy`。旧外部 runner 的 `mounts[].direct_remote_data=true` 描述不符，
已在 `scope-notes.json` 纠正口径，原始报告不改写。

首次离线 head21/ACK0 后追平；SIGKILL 后 head38/ACK21，同库重启追平；
在线阶段55，空库重建期间继续写入，实际捕获 S=62 并续传至72。
该组不是空闲重建测试，空闲情形由前述双机组验证。

两个挂载均验证 create、跨挂载完整内容、rename、hardlink inode/nlink、unlink、
目录改名和二进制 xattr。四阶段共 8 个 payload、1,311,464 bytes，全部通过完整字节、
CRC32/IEEE 与 SHA256 校验。最终源 ACK=head=trim=72、Bytes=0、pending=false；
目标 cursor=72，保留 S=62 的 receipt（56 records、4,254 bytes）。
停机后 62 条完整业务 KV 的两端摘要均为：
`50f07f9e015cc5b0eee6e2062021c9b8195cd48e43f2bbedd692dd721f62766e`。

13 个自有进程全部退出，两个挂载普通卸载后消失；独立后验检查与 `/cpfs` 前后核对通过。
先前一个缺少 VCS stamp 的不同 ELF 探索轮也成功并清理，保留于
`/data1/compactfs-eventual-snapshot-fuse-5okw8xi2`；正式结论只用上述同一干净 ELF 复验结果。

## 门禁与范围

另跑六组现有真实 RPC 回归：外来 principal/role/namespace/Home 拒绝、精确 ACK 校验、
空闲时身份/游标回退、快照上传/receipt 保留 tail、外来快照凭据和未来 receipt 拒绝，全部通过。
原始输出在双机根目录 `negative-gates.log`。

当前能力仍是单 Home 写入、复制专用副本；两个 FUSE 客户端都连接 Home，
没有验证副本文件服务、自动切主或多写者冲突合并。跨机组的三份 Data 在源机，
不代表跨机 Data 灾备；SIGKILL/更换自有数据库不等于断电或介质故障。
双 FUSE 与两物理机是独立验证组，本轮不运行 xfstests，也不产生吞吐结论。

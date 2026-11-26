# 节点短租约的注册重试退避

Data/Compute 的注册循环原先在一整轮 Meta seeds 都失败后固定等待 1 秒。若配置的
heartbeat 为 30 ms、Meta registry lease 为 500 ms，一次短暂 Authority barrier 导致的
心跳超时会被放大：barrier 已释放，节点仍等待，原 lease 到期后 Data 拒绝请求。

[registerNode](../cmd/server/node_failover.go)现在把整轮失败后的等待限制为
`min(heartbeat, 1s)`。默认 heartbeat 为 5 秒，仍等待 1 秒。只重试原有幂等
`node.register`/`node.heartbeat`；新连接仍从 register 开始，只有合法成功 ACK 才写入
本地 lease expiry。没有延长 TTL、放行过期 lease、重试文件写入或修改认证规则。
现有 CLI/TOML 入口及线协议保持兼容，没有新接口或卷格式。

## 确定性回归

[新增测试](../cmd/server/node_lease_backoff_test.go)使用实际单 voter weighted Authority、
认证 registration RPC 和 Data HTTP handler。持有与备份 capture 相同的真实 ViewBarrier，
让一次 30 ms heartbeat 超时，随后在原 500 ms lease 到期前释放 barrier。
旧固定退避代码在原期限前未获续租 ACK，Data HEAD 实际返回 `403/unavailable`；
修后必须在原期限前收到 ACK，合法 HEAD 才能成功。

另一用例持续持有 barrier 越过原 expiry，要求 Data 仍返回 `403/unavailable`，
本地 expiry 不得在无 ACK 时推进；释放后恢复。HEAD 不发布对象，PUT 计数保持零。
fixture 的所有资源在创建后立即登记清理，停止并等待注册循环后关闭 RPC/HTTP/Data/Authority。
这些是同进程服务与实际 TCP 回归，不是三 RF3 Data、跨机或掉电验证。

## 触发背景与验证范围

未提交 WAL-only 候选的首次七包 race 在
`TestMetaRaftNamespaceBackupRestoreGenesisPreservesOtherTenant` 的写入处返回通用 Data 403。
该操作位于 namespace 备份完成后、恢复和新 Meta 组启动前。原日志没有保留 AuthCode；
此前 clean `ba6058d` 与候选各一次独立 target race 均通过，不能据此认定偶发或关闭原归因。
上面的确定性回归证明固定退避缺陷及其 `unavailable` 拒绝链，不能证明原日志中每次拒绝的原因。
长于 lease 的备份 barrier 仍可合法导致拒写。

本步旧代码负控、修后普通/race、全仓 test/vet/build 与源码 SHA 见
[机器记录](node-registration-backoff-20261126.json)。独立修复先于 WAL-only 性能 A/B 提交，
后续两端都包含它。没有本步吞吐结论。

独立 clean 基线加本步两文件的 1,352 个 Go/mod/sum 输入前后 SHA 完全相同，
其中生产输入 711 个，root 又按 Git base 加两文件逐项复核。最终旧代码负控 wall 4.141 s
预期 exit 1；修后 focused 普通/race wall 3.348/7.976 s，cmd/server 全包普通/race
wall 28.667/42.069 s，全仓 test 33.198 s（54 个 ok 包，其中 5 个 cached）、
vet 3.498 s、build 13.318 s，均 exit 0。早一轮长 TMPDIR 的两项 Unix socket bind
失败保留在隔离根；最终使用短 disk4 TMPDIR，未删除相关测试。

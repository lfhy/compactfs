# 分布式实现收尾验证

代码验证版本为 `a557797`。纯 Go 全量测试、全量 vet 和 trimpath 构建通过；最终构建的 VCS 状态为 clean。相关并发包 race 通过，`cmd` 的完整 race 还启用了真实 Meta supervisor 和 Compute 子进程测试。二进制 hash、命令及本机原始日志路径见[验证 JSON](distributed-release-validation-20261109.json)。

完整回归曾暴露测试夹具给两个尚未绑定的服务分配了相同端口，表现为 `address already in use`。修复后，主备在线备份与恢复的 race 回归连续 10 轮通过，完整 `cmd` race 也通过；原失败日志保留，未将失败记录改写为成功。

跨物理机产品进程复验使用 `bcfad7f` 加当时工作树构建，明确保留其不同的二进制 hash：

- 账号回归通过 13 项检查，包括多 AK 共享、空间隔离、只读身份、Auth/Gateway/Meta 故障重启、在线配额、撤销持久 ACK、空间改名和管理员自轮换。
- 四 Data 节点池通过远端停止后的 RF3 修复、重上线加权迁移、draining 迁出，以及重新挂载后的完整读回。

之后的双角色备份恢复修正另用真实认证 WebSocket 复制回归验证：独立恢复的主、备产生完全一致的 WAL Entry/payload/hash，Recover/Activate 后可提交新 namespace 和 RF3 placement；备用始终不能提供用户读取或自行激活。最终全量普通测试包含此用例。

本次短负载复验不作峰值带宽结论，也不替换早前[页对齐写入对照](cluster-maintenance-validation-20261109.md)及[批量签票对照](read-grants-validation-20261109.md)的原始样本。

# Auth 与 Meta 的自动故障恢复

Meta 和 Auth 分别运行独立加权 Raft 组。`cpfs server init` 默认建立各自的单成员组；要获得故障容错，在首次初始化时为每组配置足够的投票成员。部署命令、成员地址与网关拓扑见[加权 Raft 部署](weighted-deployment.md)，Auth 身份库和灾备步骤见[Auth Raft](weighted-auth.md)。

选举、管理变更提交和线性化读都需要严格超过组内总票权的一半。Auth follower 只接收已认证的复制请求，不查询账号、不签票、不接受管理写入。Meta 少数派不能发新计划、续节点租约或发布文件版本；网关按明确 leader 与共识 generation/term 路由，发现不授予领导权。

主节点故障后，存活多数自动选举，无需手动提升或外部切主脚本。成员正常重启保留状态；单个磁盘丢失后须先获得其他成员的 quorum 恢复证明，再追齐完整提交前缀、持久绑定投票状态。不能删除状态后重新使用初始投票文件，也不能用不同初始账号表拼接已有 Auth 历史。

共识 generation/term 与 STS 的 AuthEpoch/incarnation 分开。普通 Auth 或 Meta 换主不推进业务签票代数；已批准且未撤销的不可变数据流可在有效期内完成。立即撤销依赖 OriginAK/revision 持久门禁，统一失效旧票据则需要协调更新签票代数并取得节点确认。

客户端只自动重试可安全重放的查询，重新认证并核对命名空间、卷与格式。结果未知的修改不重放；旧句柄返回 `ESTALE`，应用需要重新打开并核对结果。

完整组丢失多数或所有可信日志时，进入离线灾备流程。Auth 严格恢复永久退休备份中的用户 AK、保留账号和配额，并为新组保留一致恢复 seed；服务/admin 身份仍须以最新可信撤销记录对账。Meta 使用经过校验的完整应用 journal，通过 `server raft-init --journal` 生成新共识 genesis；完整备份与单空间恢复到三份空 native 的正常及 race 回归已通过，步骤见[Meta Raft 灾备恢复](weighted-meta-recovery.md)。

真实两物理机的 Meta 自动换主、空盘恢复及 RF3 修复记录见[跨机验证](weighted-crosshost-validation-20261109.md)。该记录使用单成员 Auth，不证明 Auth 多节点的跨机容错；Auth 多节点真实 HTTP 测试范围见[Auth 验证](weighted-auth.md)。

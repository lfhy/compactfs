# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. 立即修复 `direct.renew` 客户端的全局 event epoch `+1` 假设：writerlease Epoch 可被其他 writer 推进，客户端只应要求严格前进、fence 不变且期限有效；增加并发 Acquire/Renew 使 epoch 跳号的真实协议回归。
4. 为 admin RPC 增加 `cpfs` 管理子命令与受认证的自动化操作文档；验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
5. 增加续租时对已 prepare 写票重签的可选能力；明确已准入 Data bearer STS 在撤销/FenceAll 后的 orphan 与请求期限，并推进跨 leader 物理 GC。
6. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。

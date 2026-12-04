# HashiCorp seed source-capture gate

2026-12-04 `PrepareHashiCorpAuthoritySeed` 增加可选 `SourceCapturePath`，CLI 对应
`--source-capture` / `cluster.migration_authority_seed.source_capture`。配置后，seed
executor 在创建任何目标成员目录前加载有界 canonical capture，并绑定：

- exact Authority manifest/source cut、weighted membership 和 durable source fence；
- fence 中的 native migration ID；
- capture CPFSAIM1 image 与 image artifact 的 SHA、字节数和完整内容。

capture 路径也必须与 source、image、quarantine、目标成员目录不重叠，且不能通过
symlink 逃逸。capture 缺失、漂移或与 image 不同会在首次目标写入前 fail closed；
旧 spec 未提供该字段时保持原有 seed-only 兼容路径。真实 `migration-authority-seed
prepare` CLI normal/race 通过有效 capture 生成目标目录；image 漂移和缺失 membership
均在目标写入前拒绝，CLI 参数解析回归也通过。

该 gate 是离线输入一致性检查，不执行 WAL/native log conversion、Node.Start、owner
drain、跨目录事务或 serving 授权，也不解决 source fence 读取到 target start 之间
的 TOCTOU。跨物理机、掉电和正式性能资格仍未闭合。

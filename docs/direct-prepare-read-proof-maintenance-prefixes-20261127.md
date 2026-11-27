建议主树维护前缀（只在 root 最终 docs commit 使用；不要复制 Q/source 候选 11 份文档）：

2026-11-27 direct.prepare 同 RPC 读证明候选未采纳：固定三对 c1/c8 各侧中位观察 +1.067184%/+0.138715%，c8 仅 1/3 对正向，未达预声明 +5% 与至少两对正向。完整 QA、weighted/HashiCorp 普通及实际 race、首审和只读核账通过不能称提速；同进程局部 2→1 不能当 AB 命中率或事务节省。8 个生产路径、4 个新测试和 11 份候选文档仅留 disk4；主树 1384 canonical e5a 仍原 fresh Gate+fresh RF3 signer，无新 ReadProof 生产 API。见 [筛选报告](direct-prepare-read-proof-screen-20261127.md)。

精确更新层级：

- 根 `AGENTS.md`；`cmd/AGENTS.md`、`cmd/server/AGENTS.md`。
- `fs/AGENTS.md`、`fs/cluster/AGENTS.md`、`fs/cluster/authority/AGENTS.md`、`fs/cluster/files/AGENTS.md`。
- `utils/AGENTS.md`、`utils/raft/AGENTS.md`。
- `docs/AGENTS.md` 与拒绝报告 MD/JSON；验收总表、环境说明、最终报告在顶部当前范围注明候选未采纳。
- `codemap/AGENTS.md`、`codemap/README.md`、`architecture.md`、`flows.md`：只描述主树仍 single/fresh 路径，不加入私有 API 为当前依赖。
- `.agents/AGENTS.md`、`.agents/note/AGENTS.md`、`CURRENT.md`、`NEXT.md`、`ISSUES.md`：记录 NOT_ADOPTED、保留所有失败、cleanup v1/v2/v3 的真实归因，当前 HEAD 正式资格 OPEN；历史 PASS 保持原范围。

候选 base `6262647` 与主树 `26ecde0` 的历史澄清前缀必须合并保留；不要整文件覆盖。公开报告省略现有用户 listener 的地址，只引用私有原件 SHA；所有证据仍限 disk2/disk4，同宿主不能外推跨物理机或物理掉电。

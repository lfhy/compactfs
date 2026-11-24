# Meta HashiCorp 命令层 gate

2026-11-24 新增 Linux opt-in `cmd/server/TestMetaHashiCorpStartupFailover`。设置
`COMPACTFS_META_HASHICORP_INTEGRATION=1` 后，测试在临时目录生成三节点角色、独立 mTLS CA/成员证书和
静态 HashiCorp 成员，启动真实 `MetaServer.Run`、Gateway、Auth 与三份 Data 服务。

测试实际通过 Gateway 创建并同步文件，停止当前 Meta leader 后等待新 leader 并读回旧文件、写入新文件；
随后停止第三节点，使集群没有多数派，验证 mutation 在建立会话或提交前被拒绝；重启旧节点后再读回两份
文件。证书 pin、group/generation、namespace/placement participant 注册和 HashiCorp FSM 都由生产启动路径
执行，测试没有替代 transport 或直接调用内存状态机。

验证命令：

```bash
COMPACTFS_META_HASHICORP_INTEGRATION=1 CGO_ENABLED=0 GOWORK=off \
  go test ./cmd/server -run '^TestMetaHashiCorpStartupFailover$' -count=1 -v
GOCACHE=/srv/compactfs-xfs/disk4/cpfs-go-cache \
GOMODCACHE=/srv/compactfs-xfs/disk4/cpfs-go-modcache \
COMPACTFS_META_HASHICORP_INTEGRATION=1 CGO_ENABLED=1 GOWORK=off \
  go test -race ./cmd/server -run '^TestMetaHashiCorpStartupFailover$' -count=1
```

本 gate 是同一 Linux 主机上的 loopback 证据，只证明 `cmd/server` 的 HashiCorp 组装和故障语义。它不证明
跨物理机网络、真实端口隔离、动态成员、证书轮换/吊销、native domain 停机迁移或物理掉电恢复；这些仍由
验收矩阵和 ISSUES 跟踪。

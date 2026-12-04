# weighted Auth live-stale veth window（2026-12-04）

本步补齐 weighted Auth netns 测试缺口：原测试在替代选主前直接杀死旧 leader，无法证明旧进程存活时网络恢复后的第一笔 stale mutation 会被拒绝。现在只修改 `cmd/auth/weighted_network_netns_linux_test.go` 测试路径，生产代码、RPC 协议、卷格式和默认 engine 不变。

真实测试在三个自有 Linux network namespace 中运行三个 weighted AuthServer 子进程。旧 leader 的 veth 被隔离但进程保持存活；剩余多数派提交 replacement namespace 后恢复 veth。恢复连接的旧 leader 首次 `CreateNamespace` 返回错误，旧端 `Last=Committed=Applied=3` 保持不变，replacement cut 为 4；随后保留原有 kill/restart 追赶和 catalog 读回断言。

普通命令 `CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTH_WEIGHTED_NETNS=1 go test ./cmd/auth -run '^TestAuthWeightedNetworkIsolationNetNS$' -count=1 -v` 耗时 2.913s，日志 SHA-256 `1e40b854a5fd477ecb451fb4b183738856c28c300ef0eada5754a4db853acd53`。race 命令 `CGO_ENABLED=1 GOWORK=off ... go test -race ./cmd/auth -run '^TestAuthWeightedNetworkIsolationNetNS$' -count=1 -v` 耗时 4.513s，日志 SHA-256 `7d7b312d9bbe5270fc56482e01e8784d6e023d5e805db49be57ee74e9bae4632`。工件根均在 `/srv/compactfs-xfs/disk4`，成功测试的内部 netns/进程目录已清理。

这是真实同宿主 veth/namespace 和多进程 Auth 证据，闭合 weighted Auth 的 live-stale replacement-cut 窗口；不代表跨物理机、掉电、完整 source operator、HashiCorp target rollout 或正式性能资格。

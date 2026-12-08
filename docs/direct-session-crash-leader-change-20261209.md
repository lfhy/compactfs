# direct/session：publish-before-commit 崩溃 × 真实 Raft 换主（2026-12-09）

## 目标与结论

把此前分开的两段证据合成一条真实多进程时间线：

- 真实三进程 HashiCorp Meta（`/root/compactfs/bin/compactfs`, mTLS + peer pin）与三 RF3 Data；
- 子进程完成真实 `direct.begin` → RF3 上传 → `direct.publish`，不执行 `direct.commit`，写并
  `fsync` 精确 witness（inode、baseline、paused 载荷、lease Record、List、published `chunk.Ref`），
  随后对自己 `SIGKILL`；父进程校验 `WaitStatus` 确为 `SIGKILL`，只从 durable witness 重建身份；
- 旧 leader 被真实 veth 隔离，另一个进程选出 leader（term 4）；旧 session/handle/lease 在
  `direct.begin`、`direct.commit`、`direct.publish_commit` 上全部 `EBADF`，plan commit 为 `ESTALE`；
- 替代 writer 在旧 lease 过期前获得同一 inode/range，fence 2→3，并完成映射读回。

结果：**PASS**，`19.335s`；`-count=2` `38.632s`；focused race `19.858s`。

## 未闭合边界（明确失败证据）

这条时间线**没有**执行在线孤儿 GC，因为产品当前 fail closed：

- 给 Meta 加 `--maintenance-gc=true` 时，所有 HashiCorp 成员立即返回
  `Raft online GC requires replicated deletion fencing` 并退出；Data 随健康检查 503。
  失败现场保留在 `/srv/compactfs-xfs/disk4/compactfs-hashicorp-netns-3059387661`。
- 不加该 flag 时，`server maintain gc` 被 `EnableGC` 拒绝（403），所以显式 GC 也不可用。

原因不是 TTL 配置不足，而是 GC 的 publication freeze 只在执行 GC 的进程内生效；
分区中的另一个 Meta 仍可能发布。真正的在线删除需要把删除/冻结决定写进复制的 Raft 日志，
让所有 writer 在同一 epoch 观察（replicated deletion fencing）。这仍是 **OPEN**，不能用
进程内 mutex、TTL 或测试侧直接 unlink 冒充。

因此本次断言的是诚实的当前边界：崩溃 writer 的 RF3 object 与 descriptor 在三份 Data 根上
字节存在、未被替代 leader 误收，也未替换已提交映射；替代内容按字节读回。

离线 GC 本身已有真实证据：`fs/cluster/placement/gc_test.go` 与
[direct-crash-publish-gc-20261208.md](direct-crash-publish-gc-20261208.md) 在 replacement
service instance 上执行真实 `Store.GC` 并删除 1 placement + 3 objects + descriptor。

## 复现

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=$PWD/bin/compactfs \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=2 -timeout 15m
COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=$PWD/bin/compactfs \
  CGO_ENABLED=1 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -race -timeout 20m
```

产品二进制 SHA-256 `34ad6d23e37212a0aaf354441f48635eada17e4cce6bd8512c4119476fbc881b`，
源码 HEAD `528d4bbe`，本次只改测试、文档与交接笔记。

## 证据摘要

| 项 | 值 |
|---|---|
| crashed lease/object | `jJWpvzGm…` / `b83405435aa692689de9af19ffd6d79d` |
| 旧 session 拒绝 | begin/commit/publish_commit = `EBADF`，durable leases = 0 |
| 替代 fence | 2 → 3（旧 token 过期之前） |
| 孤儿保留 | 三份 Data 根均存在 object + descriptor，4096 bytes |
| 替代读回 | `netns-replacement-committed` 精确字节 |

## 边界声明

同宿主 netns/veth、loopback、真实进程与真实 Raft 日志，但不是跨物理机；不含物理掉电、
生产 24h retention 或正式性能结论。

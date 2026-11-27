# HashiCorp Meta product netns gate at `05914a4`（2026-11-28）

当前 HEAD `05914a4` 重新运行了 `cmd/server` 的 HashiCorp Meta 真实产品门禁。三 个 Meta
和三个 RF3 Data 是独立 OS 进程；Meta 节点各自在自有 named network namespace/veth 中，
故障通过关闭 follower、双 follower 和旧 leader 的 namespace veth 注入。测试还覆盖 RF3
发布后暂停 writer、替代 leader Fence、旧 commit `ESTALE`、重启追赶和 native admission。

所有产品/测试临时目录位于 `/srv/compactfs-xfs/disk4/cpfs-netns-05914a4-r1`，未访问
`/data1`；运行结束后 `cfspns*` namespace 和产品进程均为空。

| 运行 | 产品 binary SHA-256 | 结果 |
| --- | --- | --- |
| pure Go | `e12adcc431589d6513604bdebbdf413f641ec80944658527cb0230b0bd480bf8` | PASS，15.878s |
| race product + race harness | `11343618f8bc300f1fe5db248ba6c803b2b5bd9f91309f90426a3ca0307a0b4f` | PASS，27.421s |

命令均为 `COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=<binary> CPFS_META_HASHICORP_PROCESS_WORK_ROOT=<disk4-root> TMPDIR=<disk4-root>/tmp CGO_ENABLED={0,1} GOWORK=off go test [ -race ] ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v`。

这是同一宿主 Linux 的真实 namespace/veth、多进程和 mTLS/Authority 证据；不证明跨物理机
交换机/防火墙、shared-block fencing、物理掉电、默认 engine 切换、离线 WAL/native
migration 或正式吞吐资格。

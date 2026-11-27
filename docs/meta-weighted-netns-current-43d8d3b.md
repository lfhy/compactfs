# Weighted Meta product netns gate at `43d8d3b`（2026-11-28）

当前 HEAD `43d8d3b` 重新运行默认 weighted Meta product gate。三 个 Meta 和三个 RF3 Data
是独立 OS 进程；Meta 节点各自在自有 named network namespace/veth 中。测试依次关闭一个
follower、双 follower 以及旧 leader 的 veth，覆盖多数派提交/追赶、无多数派 leader
失活与 mutation 拒绝、旧 leader SIGKILL、替代 leader 提交和重启 catch-up。

所有产品/测试临时目录位于 `/srv/compactfs-xfs/disk4/cpfs-netns-43d8d3b-r1`，未访问
`/data1`；运行结束后 `cfspns*` namespace 和产品进程均为空。

| 运行 | 产品 binary SHA-256 | 结果 |
| --- | --- | --- |
| pure Go | `0b87573a99a691f3a19fbc74061f054354f2e77b5fa4d4e8006aba5390c6c193` | PASS，23.269s |
| race product + race harness | `eaa0b3f9c8777868b7a90d9070d480c0b1adb4d6a98eda19ae6f787d0940a552` | PASS，30.509s |

这是同一宿主 Linux 的真实 namespace/veth、多进程和 RF3 证据；不证明跨物理机交换机/防火墙、
shared-block fencing、物理掉电、HashiCorp 默认切换、离线 WAL/native migration 或正式
吞吐资格。

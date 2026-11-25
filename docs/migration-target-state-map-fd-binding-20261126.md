# HashiCorp target-state directory map FD binding

`cmd/server` 的 `migration-rollout` 与 `migration-target-state` 共用
`loadHashiCorpTargetStateDirectories`。此前它先 `Lstat`，再用路径 `ReadFile`，最终路径在两次操作之间被替换时，
canonical decoder 可能消费未被前置检查的内容。

现在 loader 通过平台稳定读取器取得 bounded bytes：Linux 以
`O_NOFOLLOW|O_NONBLOCK` 打开最终组件，在同一 fd 上检查 regular、1..64 KiB，读取后再次检查尺寸并要求字节数与
fd 尺寸一致；非 Linux 保留 `Lstat` 的最终 symlink 拒绝和同一 fd 的尺寸复核，以保持可移植构建。之后仍执行
未知字段、尾随值、重复 key 和 canonical JSON 校验。

回归覆盖 canonical map、duplicate key、final symlink，以及 Linux/非 Linux 编译路径。该修复只绑定本机 operator
输入的最终文件 inode；父目录 symlink、文件内容语义、服务 drain/fence、跨目录事务、跨物理机网络和掉电恢复仍由
上层 operator/环境负责，不能由此宣称生产迁移完成。

验证：

```text
CGO_ENABLED=0 GOWORK=off go test -p 1 ./cmd/server
CGO_ENABLED=1 GOWORK=off go test -race -p 1 ./cmd/server
CGO_ENABLED=0 GOWORK=off GOOS=darwin GOARCH=amd64 go test -c ./cmd/server -o /tmp/compactfs-server-darwin.test
```

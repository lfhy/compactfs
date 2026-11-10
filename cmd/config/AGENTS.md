# cmd/config：卷配置管理命令

继承[命令约定](../AGENTS.md)。

show/path/set 的真实流程归本包；默认或显式路径统一用 conf，修改通过 lfhy/flag 原生配置 API。show 无需配置通过存储校验，递归隐藏普通与数组 S3 AK/SK/token；错误类型也隐藏，不能因 map/slice 比较 panic。输出 -c 的新文件语义由根全局解析保留。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/config`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。

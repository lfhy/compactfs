# cmd/array：阵列修复命令

继承[命令约定](../AGENTS.md)。

array repair --all/--key 在原配置校验后取得 metadata writer 锁，只打开 backend，不创建 core 或 codec worker。已有 DB 校验持久布局；DB 丢失可先修对象后 rebuild。失败报告已完成数量，不把部分修复当成功。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/array`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。

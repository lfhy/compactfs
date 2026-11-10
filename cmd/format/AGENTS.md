# cmd/format：卷结构检查命令

继承[命令约定](../AGENTS.md)。

在 writer 所有权锁下展示持久 format、chunking 和实际引用的 codec，复用共享 metadata 选项。格式未知、缺标记或引擎不匹配显式报错，不转换或重建卷。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/format`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。

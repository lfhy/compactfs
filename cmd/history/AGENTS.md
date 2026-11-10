# cmd/history：离线文件历史命令

继承[命令约定](../AGENTS.md)。

list/versions、show、status、prune、checkpoint、rollback/restore 使用真实存储维护策略；关闭 FPGA/后台备份并要求源 DB 已存在后再校验。backend 只读查询走 native DB，journal 先由 core 恢复原 raw 依赖。替换必须 --replace，创建父目录须 --parents；路径/版本所属范围不得忽略。--at 与 --version 互斥，按时间恢复保持有界计划及进度，不能冒充在线整树快照。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/history`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。

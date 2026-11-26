# Auth migration-fence operator CLI（2026-11-26）

`cpfs server migration-fence` 现在接受 `--service meta|auth`，默认仍为 `meta`。Meta 服务继续访问 `/v1/control`，使用 admin identity 中的 `MetaNodeID`；选择 `auth` 时，命令把 `--server` 或 `--gw` 解析到 `/v1/auth/control`，并把 RPC 目标 NodeID 固定为 `auth`。Auth 没有从 admin identity 推导服务地址，因此未提供 `--server` 或 `--gw` 时命令会 fail closed。

`fence`、`clear` 和 `status` 仍使用同一套 admin RPC、严格 fence JSON 和超时边界。该命令只负责向已运行的控制服务发送 authenticated Authority migration RPC，不停止服务、不复制 native/WAL 状态，也不替代 Auth handler 的 quiesce proof。

验证覆盖命令解析、Auth 控制路径、RPC NodeID 覆盖和 admin principal；Auth 服务自身的 migration handler/quiesce 行为由 `fs/cluster/auth` 与 `cmd/auth` 的既有测试覆盖。证据边界是同一宿主的真实 HTTP/RPC 接线与身份校验，不是跨节点 drain/fence、跨物理机网络、整机掉电或生产切换资格。

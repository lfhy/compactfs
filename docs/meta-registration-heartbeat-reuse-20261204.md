# Meta aligned heartbeat byte reuse（2026-12-04）

`cmd/server/alignRaftNodeRegistration` 仍先解码并校验节点身份。对已携带当前 Authority epoch/incarnation 的 `node.heartbeat`，不会更新远端 gate，也不会修改注册字段，因此直接返回已经校验过的原始 JSON；`node.register` 和 generation drift 继续执行认证 gate ACK 并重新编码当前 generation。这样每次正常 heartbeat 少一次 `json.Marshal` 和对应分配，不改变 Registry lease、Authority barrier、fencing、Sync 或确认边界。

新增测试验证带有非 canonical 字段顺序/空白的已对齐 heartbeat 原字节不变且没有 gate HTTP 请求；漂移 heartbeat 仍更新持久 gate 并返回当前 generation。命令 `CGO_ENABLED=0 GOWORK=off go test ./cmd/server` 通过（40.454s），`CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server` 通过（48.475s）。定向测试 `TestRaftRegistrationAlignedHeartbeatReusesValidatedBytes` 通过（0.016s）。日志保存在 `/srv/compactfs-xfs/disk4/cpfs-registration-align-20261204-cmd-server.log` 与 `/srv/compactfs-xfs/disk4/cpfs-registration-align-20261204-cmd-server-race.log`。

这是编解码微优化的包级回归证据，不是端到端吞吐、跨物理机、掉电或正式旧/新性能资格。

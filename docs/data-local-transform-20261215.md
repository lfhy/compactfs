# Data 本地 representation transform（2026-12-15）

raw-first 异步 worker 仍先在 Meta 侧验证 raw 并计算目标 descriptor。若 replacement 使用与 raw 相同的 RF3 DataVolume，Placement 会为三份目标 receipt 发起可选的 `POST /v1/data/<target-object>` transform：Data 节点从本地不可变 raw descriptor/object 读取、用内置 CPU codec 编码，并按 descriptor-first、inventory protection、immutable payload 的顺序持久化目标表示。

三份 transform receipt 收齐后，Placement 继续沿用原有 `ReplaceRepresentation` expected-record CAS、Authority admission、placement native Apply/Sync 和随后 namespace expected-reference CAS。raw 对象不会被覆盖或删除。旧 Data 节点、不同 RF3 副本组、源对象缺失、codec 输出与 descriptor 不一致或可选接口不可用时，已产生的 immutable 目标对象可由同一 upload/attempt 幂等复用，调用方回退到原始 Meta→Data PUT；不会改变前台 raw-first 的确认边界。

该接口是向后兼容的可选 HTTP 能力，不修改卷格式、descriptor 版本或 namespace wire JSON。生产 Data 组装使用内置 CPU gzip/lz4/zstd/minlz；Meta 侧 FPGA/非默认 codec 若生成不同字节，会严格校验失败并回退，不冒充本地 transform 成功。`data:transform` 仅接受 Meta 生成的精确目标 grant，源 raw identity 从目标 descriptor 重建并再次验证。

本步只验证受影响包：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/data -run 'Test(LocalTransform|TransformFallsBack)' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/placement -run 'TestReplaceRepresentation' -count=1
CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run 'TestLocalDataTransform|TestNamespaceRuntime|TestCommand' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/data -run 'Test(LocalTransform|TransformFallsBack)' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/placement -run 'TestReplaceRepresentation' -count=1
```

这些是同宿主 Local/HTTP 机制与回退证据，不是跨物理机、掉电或正式性能资格；本步没有重跑固定副本矩阵、长测或 GPU FIO。

随后仅把 raw-first 的两个既有 SIGKILL/重启前缀接到同一 Data 本地 transform 回调，普通与 race 均通过；它证明 transform 完成后 placement/namespace 的既有恢复扫描仍可读回，不把同宿主进程杀死扩大为物理掉电资格。

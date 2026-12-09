# 回环 pprof block/mutex 运行时采样（2026-12-10）

## 目的

现有 `--pprof-listen` 只提供 Go 标准 profile 端点，block 与 mutex profile
默认没有采样率，因此不能回答写路径是否阻塞在 Data `File.Sync`、RPC 往返或
锁竞争。本步增加显式、默认关闭的运行时采样，只服务于隔离诊断。

## 接口与边界

- `compactfs server meta|data --pprof-listen 127.0.0.1:PORT --pprof-block`
  在诊断生命周期内设置 `runtime.SetBlockProfileRate(1)`。
- 同上的 `--pprof-mutex` 设置 `runtime.SetMutexProfileFraction(1)`；关闭时
  恢复启动前的 mutex fraction。
- TOML 键分别为 `pprof_block` 与 `pprof_mutex`，默认 `false`。
- 没有显式回环 `pprof_listen` 时设置任一采样 flag 会在监听前失败。
- 采样不会自动开启，不会进入业务 HTTP 端口，也不会由 profile 客户端打开后
  永久留在运行进程中。

采样率 `1` 会记录全部事件，开销显著；它只用于短时有界诊断。该功能不改变
RPC 方法、认证、数据/卷格式、Sync、RF3 回执、Lease/Fencing/CAS 或写入确认
边界，也不把任何 profile 结果升级为正式性能资格。

## 验证

`CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run 'TestPprof' -count=1`
PASS。测试覆盖默认关闭、无监听失败、CLI 开关、关闭后恢复，以及启用时
`/debug/pprof/block` 与 `/debug/pprof/mutex` 的实际 HTTP 响应。

下一步使用 clean 提交构建的产品 ELF，在 10k×4 KiB、c=8 的同宿主隔离集群中
同时采集 Meta leader、Data 的 CPU/block/mutex，确认写墙钟的实际等待点后再
做单点优化。仍不覆盖跨物理机、掉电或正式性能。

基准包装器对应 `python3 -u scripts/benchmark-multiwriter.py --profile writepath
--writepath-files 10000 --writepath-writers 8 --pprof --pprof-runtime
--build-binary --work-root /srv/compactfs-xfs/disk4`。`--pprof-runtime` 必须与
`--pprof` 同用，并把两个运行时采样 flag 只传给同宿主回环诊断端口。

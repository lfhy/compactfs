# Remote FUSE MaxWrite 协商（2026-12-15）

## 目的

远程 FUSE 的单次请求上限此前固定为 1 MiB，而 Files 握手已经有不可变的
`VolumeInfo.MaxIO`。当服务端窗口更小（例如旧的 local-export 固定 chunk 窗口）时，
内核仍会交给客户端一个更大的 body，客户端随后拆成多个 `write.plan`/HTTP body/ACK，
产生无效的分配和控制往返。`--local-export` 已将 Files 窗口恢复到 4 MiB；本步把
FUSE 的默认调度提示也绑定到实际握手值。

## 实现边界

- `fs/cluster/files.Client.RemoteMaxIO` 在 `connectionMu` 下读取握手得到的
  `MaxIO`，只作为导出适配器的传输提示；它不是写权限、chunk 几何或持久化保证。
- Files 重连现在要求 `MaxIO` 与初始握手完全相同；服务端改变窗口会返回
  `ESTALE`，不会让已挂载客户端带着旧上限继续发送。
- `export/fuse.Mount` 在调用方没有明确给出 `MountOptions.MaxWrite`（零）时，
  对实现 `RemoteMaxIO` 的远程 Access 使用该值；显式值优先。未知 wrapper 保留
  1 MiB 历史默认，内核/`go-fuse` 仍可按 `max_pages` 裁剪。
- `cmd/storage` 的 `--max-write`/`fuse.max_write` 默认改为零（自动），已有非零配置
  仍是显式限制。local、unknown-remote 和旧配置的有效行为保持兼容。

该步没有改变 `core.Access`、Files wire/volume format、Lease/Fencing、CAS、hash/ACK、
Sync 或任何确认边界，也没有改 direct placement 服务。它只减少客户端在协议窗口不一
致时的拆分；不构成 GPU 吞吐、跨物理机、掉电或正式性能资格。

## 定向验证

只运行了本步直接覆盖的测试：

```text
CGO_ENABLED=0 GOWORK=off go test ./export/fuse -run '^TestNegotiatedMaxWrite$' -count=1
CGO_ENABLED=0 GOWORK=off go test ./cmd/storage -run '^TestFuseMaxWriteDefaultsToNegotiatedRemoteBound$' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^(TestRemoteMaxIOReturnsNegotiatedVolumeBound|TestReconnectRejectsMaxIOChange)$' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse ./cmd/storage ./fs/cluster/files -run '^(TestNegotiatedMaxWrite|TestFuseMaxWriteDefaultsToNegotiatedRemoteBound|TestRemoteMaxIOReturnsNegotiatedVolumeBound|TestReconnectRejectsMaxIOChange)$' -count=1
```

没有重复 GPU FIO、固定副本/RAID 矩阵或长测；性能指标仍沿用
[local-remote-raid0-20261214.md](local-remote-raid0-20261214.md) 中最后一次有效诊断，
待后续有新的受影响源码目标时再安排单次实测。

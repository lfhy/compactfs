# 远端一致性与 Home writer fence

远程客户端的 `RemoteConfig.Consistency.Mode` 默认为 `strict`。`eventual` 是显式策略标记，供调用方在采用有界陈旧元数据副本时声明接受较弱的读取新鲜度；它不会改变写操作或 `fsync` 的确认边界，也不会启动本地 durable outbox。

`HomeEpoch` 与 `MinSeq` 是可选的连接门禁。服务端在 `VolumeInfo` 中通过 `HomeEpoch` 和 `MinSeq` 广播当前 authority 代与已提交序列，组装服务时可用 `ServerConfig.HomeEpoch`、`ServerConfig.MinSeq` 设置。客户端首次 `volume` 握手和断线重连都会校验：填写了 `HomeEpoch` 时必须匹配，服务端 `MinSeq` 不能低于客户端要求；不满足时返回 `ESTALE`，旧连接不会被安装为当前会话。

Go 调用方可以直接提供策略：

```go
option.WithRemote(option.RemoteConfig{
    Server: "http://gateway:7420",
    Consistency: option.ConsistencyConfig{
        Mode:     option.ConsistencyStrict,
        HomeEpoch: "meta-term-17",
        MinSeq:   9001,
    },
})
```

`mount` 和 `blk` 使用同一组配置：`--consistency strict|eventual`、`--home-epoch`、`--min-seq`，TOML 键位于 `storage.remote` 或 `block.storage.remote`。省略 fence 表示接受服务端当前代；省略模式仍是 strict。Durable WAL、序列分配和故障后的副本恢复由 authority/raft 组件负责，本接口只提供客户端可复用的策略和握手门禁。


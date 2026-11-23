# 远端 FUSE 元数据租约实测

本轮把显式 `files.Client.MetadataCache` 的 TTL 传给远端 FUSE 的正属性和正目录项租约；严格客户端仍使用零 TTL。测试在 `/data1` 的独立目录运行真实 `files.NewServer`、认证 WebSocket、FUSE 挂载和子进程 `stat`，没有触碰生产 `/cpfs`。两种模式使用同一 bbolt/Local 卷、1024 个文件、同一校验表和 AB/BA 顺序。

主线严格/缓存对照的原始报告为 [`summary.json`](/data1/compactfs-remote-meta-cache-current2-20261116/summary.json)，候选租约版本为 [`summary.json`](/data1/compactfs-remote-meta-cache-51be309-longttl-20261116/summary.json)。两次均通过完整性、跨客户端 SetAttr、源文件未变化、生产挂载未变化和清理检查；两个 `after.json` 都记录 `production_unchanged=true`、无残留挂载。

候选 30 秒 TTL 的四轮 formal `stat` 中，严格模式中位 **2,996.65/s**、每轮约 **12.3k** 元数据 RPC；缓存模式中位 **973,713.52/s**、RPC **0**，中位约 **324.9 倍**。跨客户端修改不会主动收回已经发出的内核租约；本次修改后的缓存挂载在约 **24.33s**（小于 30s TTL）后看到新 size，严格挂载约 **0.55ms** 可见。旧属性在租约有效期内可见是显式 bounded-stale 语义，不是失效失败。

因此该历史候选只有配置了正 `client-metadata-cache-ttl` 的远端 FUSE 才使用该租约。上面的 24.33s 是该次观察，不是理论上限：缓存旧项接近到期时若重新发放完整内核 TTL，两层窗口可接近 2×TTL；任意长的在途响应和 eventual 服务端滞后不受该数约束。严格读取还要求客户端和服务端均使用 strict，不能仅凭 TTL=0 推断。当前 wrapper 缺少 TTL 能力会 fail closed；当前远端 READDIRPLUS 已不预取属性，详见[最新缓存契约](metadata-client-cache.md)。该历史回归是本机 loopback、热 1024 文件工作集，不能外推物理网络、冷缓存或持久化吞吐。


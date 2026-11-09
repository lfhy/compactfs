# clusterstore：三副本对象索引

继承[根约定](../../AGENTS.md)和 [fs 指南](../AGENTS.md)。

- 作为 backend.Backend 适配器，复用 clusterdata，不修改现有 chunk 编码；存入的 payload 是 opaque raw 表示。
- 本地 bbolt 索引属于唯一 Meta writer。外部进程锁、主从复制和 fencing 由组装层承担；本包不声称提供跨 Meta 共识。
- rendezvous 选择三个不同且 Healthy 的 NodeID；不足三个显式失败，不降低副本数。所有持久 receipt 成功后才能提交并同步索引；失败的实体保持不可见 orphan，v1 不做 GC。
- 索引记录 NodeID 和 storage incarnation；读取重新解析当前入口并校验 incarnation，按副本故障回退，每次完整验证。
- Put 可更新索引到新实体，PutImmutable 不覆盖既有索引。Delete 只删除索引，不删除实体。元数据枚举设置上限，超限显式失败。
- 输入归调用方，返回前消费且不关闭；Get 返回已校验内存 reader，调用方拥有。并发及对象长度有界；Close 前调用方停止新操作。
- 一个副本失败时取消兄弟上传属于内部清理；调用方 context 有效时不得把这些 context.Canceled 混入返回值，否则上层可能映射 EINTR 并无限重试 fsync。先记录首个真实失败，回收全部请求，再区分调用方取消与副本失败。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/clusterstore ./fs/clusterdata`，并运行相同包 race。使用真实 Local Data、HTTP 与 bbolt，覆盖三副本提交、重启、故障回退、不足副本、上传失败不发布和取消。

- Prepare/Publish 分离 RF3 规划与持久回执发布，后者由调用方先验签，再核对精确 descriptor/upload/attempt 和三个不同身份。SetCommitter 在共享 Authority gate 中提交确定 mutation；域 marker 与修改同事务持久化，全局 seq 允许其他域和 abort 占位。

- Snapshot/CheckSnapshot 导出和校验有界原生索引镜像；只有持共同 Authority barrier 时才可与 namespace/authority 配对为协调检查点。恢复核对域水位与副本持久身份。

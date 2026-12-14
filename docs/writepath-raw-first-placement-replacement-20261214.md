# Raw-first replacement primitive

当前写路径的 direct client 仍会在确认前同步编码。此步只增加 placement
层的安全基础，不改变现有客户端行为：`Store.ReplaceRepresentation` 在
`expected` placement fingerprint 上做 CAS，使用新的 descriptor/编码字节完成
RF3 上传、receipt 校验、Authority admission、索引 Apply 和 native Sync。

旧表示的 DataVolume 和物理对象不会被删除。这样 namespace 仍持有旧
`chunk.Ref` 时，可以按旧 `DataVolumeID` 继续读；后续 namespace CAS 成功且
根感知 GC 确认无引用后，才允许回收旧对象。并发 writer、重复 compact 或
过期 expected 均返回 `ErrPlacementChanged`，不会覆盖新 canonical 表示。

本步没有开放 wire capability，也没有把生产 Meta 切到 raw-first；后续
必须在此原语之上加入独立 compaction worker、namespace ref CAS、崩溃恢复和
旧客户端兼容测试，再进行真实性能 A/B。测试为本地三 Data HTTP/RF3
fixture，不能外推跨物理机、掉电或正式性能资格。

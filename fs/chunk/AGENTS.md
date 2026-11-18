# chunk：内容寻址、去重与对象表示

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。

## 架构与开发思路

- `chunk.go` 定义 XXH3-128 内容标识、Ref、分块和 staged 格式；`store.go` 完成去重、编码、重试和后端读写。
- `file.go` 处理不可变文件输入，映射/拷贝视图复用 utils.FileBytes；`range.go` 优化 raw 范围读取，`output_pool.go` 约束输出复用。
- `raw_read.go` 仅对无编码缓存的非文件 raw 流、相等的 RawSize/StoredSize、容量足够的 bytes.Buffer，借其未发布尾部直接读取；完整长度与终结EOF/错误验证后才提交Len。最终数据同次附带的非EOF错误、尾部CRC错误、取消、无进展和长短读均不发布输出。文件/mmap、通用writer、压缩和编码缓存路径保留原实现；不增加范围读取或减少后端对象字节。
- 哈希始终针对原始内容；`PutFileWithHash` 仍需核验，不能把上游给定哈希当成可信数据。
- `ValidateHash` 只验证规范 digest，不分配对象键；仅需要索引校验的调用方不要通过 `Key` 构造后丢弃路径。`Key` 保持同一格式验证和对象目录布局。
- RAID/EC 通过 chunk.Store.Backend 注入 backend.Array，位于压缩/去重之下，不在每种 codec 或导出协议复制实现。array_test.go 覆盖压缩引用、混合 Local/Memory、整成员丢失后的解码与修复。
- 压缩输出不小于原文时保存 raw；去重命中必须识别已存在对象的真实表示，不能按当前编码器猜测。
- 发布不可变对象不得覆盖并发提交的已有表示；文件导入共享 inode 时，源必须永久保持不可变。
- `codecs.go` 固定 codec 注册表并把 FPGA 生产者名称规范化为实际 wire format；读取按 Ref.Codec 选解码器，未知名称明确失败。
- 保留格式校验和上层长度检查；发布前哈希核验与逐次读回重哈希是不同保证，后者不是现有通用能力。重试有界且响应取消，写失败不能发布成功引用。

- `cdc.go` 提供固定参数的归一化 Gear/FastCDC v1；`manifest.go` 在固定 raw 窗口内切叶子并内联有序二进制引用。顶层 Hash 对完整窗口，backend 只存叶子；禁止嵌套与 staged 子块，读取检查边界、逐块/整窗 hash 后再输出。固定模式不走 CDC 路径。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/chunk ./codec/... ./fs/core`；关注同 hash 并发、格式切换、raw 回退、文件导入失败与完整性检查。

- ExistingReference 解析去重胜方实际 codec；ManifestReference 复用版本化 CDC 格式。DecodeVerified 只对有界编码表示解码，验证原文长度/XXH3 后交付；未知算法显式失败，不按当前 encoder 猜测。

- 可选Admission在Put、PutFile、PutFileWithHash共用入口限制完整上传任务，CDC所有叶子与重试只占一个许可，并在成功/失败/取消时释放；编码、完整性检查和持久提交顺序不变。由fs/option与core组装，chunk不依赖RPC调度器。

- Ref 的可选 DataVolumeID/EncodedHash 是可比较的定位与完整表示字段，不参与原文hash/Key。ValidateLocation要求两字段同空或均为32位小写hex，raw表示EncodedHash必须等于Hash，staged/sparse/CDC父引用不可带定位。CDC codec/manifest 为 compactfs-cdc-v2/CFSCDC02，每叶保存两个长度前缀字段并严格校验；旧v1 manifest不双读。
- ReferenceResolver 是Backend可选的 ResolveChunkReference(ctx,hash,rawSize) 能力，返回唯一已提交表示；普通Put的已有对象、新提交、并发ErrExists和ExistingReference都使用它并核对身份、长度和定位，避免远端payload探测并保留去重胜方位置。无该能力的本地Backend保持Stat+编码识别；chunk不导入cluster。

- RepresentationPutter.PutChunk(ctx,Ref,reader)向有内容目录的Backend明确传原文hash、原文长度、实际codec与编码长度，避免把opaque编码payload误认成raw内容；reader借用、返回前消费且不关闭，错误不能降级成丢失表示描述的普通Put。保留本地FileImporter；并发ErrExists和成功后仍解析canonical引用。

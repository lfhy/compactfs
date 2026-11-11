# backend：对象存储契约

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。

## 架构与开发思路

- `backend.go` 定义基础接口、Prefix 视图及可选的 FileOpener/FileImporter/ImmutablePutter。
- `local.go` 是本地持久实现，`memory.go` 用于内存场景与测试，`afero.go` 适配调用方拥有的 Fs，`s3.go` 使用 AWS SDK v2 访问 S3 及兼容服务。
- Afero 要求底层原子 Rename 和文件/目录 Sync；同一 root 只允许一个适配器写入，不扩大实例内不可变发布锁的保证范围。能力与所有权见 [README](README.md)。
- AferoOptions 可注入 fs/cache 或按目录/容量创建有界对象读缓存；每实例隔离命名空间。填充不得发布部分对象，失败回退必须恢复输入位置，取消须关闭源 FD；修改前持锁失效缓存，失效失败中止修改，缓存不承担写入持久化确认。
- S3 不可变发布必须保留 If-None-Match；条件写失败不能返回 ErrNotSupported 触发覆盖写。保持上传校验，非 seek reader 使用临时文件准备重试，返回前释放临时文件，不关闭调用方输入。
- Local 使用临时文件、原子发布和目录同步；优化硬链接不能改变不可变对象和持久化语义。
- spdk.go实现纯Go Unix socket对象客户端，native/spdk独立进程直接访问NVMe。构造握手固定StorageIdentity，每条新连接核对同一身份；连接池有界，ctx取消和Close释放请求/流，Close唤醒等待者。Get不伪造FileOpener/ImportFile，调用方先停使用者再关客户端；不在Go构造中格式化设备。持久化、恢复及回收范围以原生服务实际实现为准。
- SPDK 请求头与 key 一次发送，上传池每个缓冲为 1 MiB payload+4 B 帧头，受现有 CSP1 帧上限约束；长度前缀和正文同缓冲发送，短输入仍逐次消费、CRC/总长及最后 n+非EOF 错误仍验证。缓冲归上传调用独占到返回时归还，不保留输入、不额外复制整对象；单次上传池缓冲比旧 256 KiB 大，不能只凭 syscall 减少断言吞吐。
- array.go/array_object.go 在编码对象之下提供对象条带、镜像及 Reed-Solomon EC。superblock 固定阵列 ID、成员 ID/顺序与几何；先持久化全部分片，再由主成员条件发布表示，最后复制提交记录。不得把部分上传当成去重命中；Stat 完成中断的记录复制后才成功。支持降级读，写入要求所选组全部成员成功。
- 阵列校验每片和重建全文 SHA-256；损坏片按丢失处理。大对象/备份通过私有临时文件和有界 stripe 流式处理，Get 的临时输出由调用方 Close 删除。Repair 不改变布局，删除使用持久 tombstone 防止回退读复活。独立阵列实例不允许并发可变写入。
- Array spool 的 CopyBuffer 借用共享池中固定 1 MiB 缓冲至复制结束才归还，SHA 与私有文件快照、输入一次消费、错误/取消删除和 Get Close 所有权不变；不是按对象大小缓存。更大的固定缓冲需计入并发内存；可重读输入的双 SHA 候选因微基准退化未启用，不让普通 ReaderAt 隐含承诺不可变。
- `Put` 必须在返回前消费输入，不保留调用方缓冲；不可变导入不得覆盖已存在的并发对象。
- 不支持文件能力时返回 `ErrNotSupported`，让上层回退流式路径，不能偷偷下载再冒充本地零复制能力。
- 对象键做路径约束；新 backend 遵守相同错误、取消、输入生命周期和 List/Stat 语义，不依赖 core 或协议层。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/backend ./fs/chunk`；覆盖并发发布、跨盘导入回退、独立链接生命周期及错误传播。

- array_config.go 将可序列化成员配置转换为 Local/S3/SPDK/Memory 后端；打开前拒绝相同/嵌套目录、S3 prefix、socket 别名与重复预期 SPDK 身份，握手后拒绝重复实际身份。SPDK 身份不符必须失败，连接不可达沿用既有降级语义。Array.StorageIdentity 的布局指纹随 Prefix 传播，由 core 固定到卷元数据。
- ArrayConfig.Open 拥有自己创建的 SPDK 客户端，任何后续失败逆序关闭；成功由 Array.Close 幂等释放，CLI Runtime 在 core 排空后调用。NewArray 继续借用 SDK 成员，Close 不关闭它们。增加叶 backend 不改变阵列散列、SHA-256、spool、提交记录或格式。

- Stat/不可变去重在补提交记录前检查全部分片存在与长度，防止修好一个对象的 superblock 掩盖其他对象缺片。Repair 初始化缺失 superblock 前拒绝外来命名空间；初始化中断仅在全部成员除 superblock 外均为空时自动续建。ArrayOptions 成员列表做防御复制。

- ArrayConfig.Open 的叶 backend 构造错误用明确失败的成员占位，已有阵列可降级打开；不得把构造失败当成空成员或格式化成功。修复介质/凭据后重开配置再 Repair；全新阵列缺成员则初始化失败。

- List 只有通过 superblock 校验的成员才能代表组内有效目录；空替换盘的成功空 List 不能证明丢失组不存在对象。任一条带组无有效成员目录时整次枚举失败，防止备份/修复误以为完整。

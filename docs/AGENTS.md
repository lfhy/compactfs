# docs：使用说明与实测证据

- history-performance-20261105.md/.json 保存 journal 各提交、旧版隔离控制、最新版路径/时间回滚、随机数据和分配/GC。记录同一负载的首轮与去重中位数，Write 和 backend 完成分开；确认策略变化不能冒充同持久性提速，不承诺所有场景 30 倍。二进制构建戳和 runner 的源码工作树戳分别保留。

继承[根开发约定](../AGENTS.md)。目录与依赖的简要入口为 [layout.md](layout.md)。

## 架构与开发思路

- 用户操作说明写在对应主题文档，代码导航、分层依赖与流程维护在 `codemap/`；避免复制大段地图形成不同版本。
- distributed-design.md 保存多机架构提案，明确 Meta/Data/Compress 解耦、节点发现与异构调度；文件 namespace、持久 placement、服务 registry 和 Data 本地对象位置分别描述，地址变更不改文件引用或数据归属。Meta 采用同步主从、隔离后手动提升；独立备份区分检查点与未来连续归档、元数据备份与完整灾备，恢复须更新 incarnation 并确认 Data 门禁。Control 发布副本布局和有界上传计划，Data 本机容量准入；逐跳读写授权、身份先于去重、旧 token 与在途读撤销边界、确认/发布前缀和故障验收必须明确。自动切换另需仲裁/fencing；规划接口必须标记未实现。
- 分布式认证拟采用 HMAC-SHA256 会话、批量受限票据和回执，目标节点本地验票并有界缓存；首版服务端 TLS 必开、客户端 mTLS 不列入契约。密钥按节点/用途/代数隔离，临时持钥材料不能签发票据；记录防重放与正常重试、密钥轮换、文件视图新鲜度及持久性边界，不用认证缓存代替一致性协议或用微基准证明整体吞吐。
- 分布式 TLS 引导采用稳定节点身份密钥、自签证书和 SPKI 固定，不依赖公共 CA、ACME、CRL/OCSP 或 DNS 证书名；每个节点/客户端一份 `*.join` 携带集群身份、seed、专属一次性加入凭据，Registry 发布地址、SPKI 与 trust/auth 代数，节点/客户端不逐证书手工分发。Go 精确固定路径须显式 `InsecureSkipVerify` 配合强制完整 `VerifyConnection`，同时核对 SPKI/期限/EKU/证书身份/Registry/HMAC 主体；客户端 mTLS 不列入首版。单 TCP TLS1.3/HTTP2 端口承载 gRPC 控制及独立数据连接；上传 client-streaming、下载 server-streaming 为首版数据面，普通 HTTP2 body 须先验证 experimental `ServeHTTP` 才可同端口，否则明确第二端口/代理。记录同端口流控/窗口、代理降级、证书/密钥重新登记、恢复 trust/auth 代数和端到端持久吞吐门槛，不能把 HTTP/stream 或认证优化当作已证明加速。
- Markdown 说明测试条件、结论和复现命令，配对 JSON 保留原始测量值、路径及版本。
- 包重命名可以更新当前复现命令；不要重写历史 JSON、旧二进制版本或原始指标以迎合当前结构。
- 性能结果注明 MiB/s 或 MB/s、数据集大小/可压缩性、缓存状态、同步边界和后台是否排空。
- [performance.md](performance.md) 是元数据、数据 I/O 与编解码的汇总入口，引用对应日期报告和原始 JSON；汇总不表示当前 HEAD 全量重测，不把独立原型数字归到生产引擎。
- spdk-20261105.md/.json 区分 SPDK 文件 AIO、fio 完成轮询、原生 NVMe 直通和 Local 对象持久化。文件 AIO 仍走内核 NVMe，不能称为直通性能；记录设备归属与 IOMMU/hugepage/io_uring 条件，不把未挂载设备认定为空盘。
- 已实现、仅接口支持、实验 build tag 和计划能力明确区分；不把 page cache 热读称作裸盘性能。
- 不提交二进制、profile 或大运行数据；必要证据通过小型摘要和可复现命令说明。

验证：检查 Markdown 本地链接、代码路径与命令参数，运行 `git diff --check`；文档变更无需重新刷卡或格式化设备。

- setup.md 维护新卷引导、setup/new/mkfs 别名、完整参数与 daemon 语义；storage-arrays.md 维护跨介质 RAID/EC 的配置、容错、持久化、修复与验证范围。
- setup.md 还维护 service enable/disable 的当前用户 cron @reboot、--auto-mount 的成功注册时机，以及 umount 按配置/位置路径同步卸载；记录 cron 环境和依赖排序限制，不能把执行生成命令的测试称为服务器重启验证。
- service-validation-20261105.json 保留隔离 crontab、精简环境启动、实际挂载/重挂与同步失败拒绝卸载的证据；真实 crontab 只校验语法，不安装测试卷任务。
- fuse-permissions.md 维护 mount/new 的 UID/GID、八进制掩码、default_permissions、allow_other、chmod/chown 与 SDK；明确挂载视图/持久化与 Afero/blk 边界。权限验证须使用不同实际凭据，记录非 root 初始化/挂载和双元数据引擎结果。

- storage-arrays-validation-20261104.md/.json 记录 9 布局真实 FUSE 的完整性/降级/修复/重建证据；脚本耗时不换算成吞吐，不能沿用旧单 backend 指标声称阵列性能。

- history.md 维护可选逐次 preimage、保留/备份、SDK 和离线 CLI；必须区分 backend 逐次远端确认和 journal 增量日志的 fsync 边界、checkpoint/缓存绑定及成本、目录/guest 一致性边界和物理 GC 未实现。

- history 的 --at 是各路径最新保留镜像选择，不等于精确任意时间点状态；记录递归范围、预览/预算/临时镜像文件、逐文件原子性和部分失败。--version 目录自身与 --at 子树不得混淆，递归 checkpoint 的 JSON 是逐行对象。

- history-validation-20261104.md/.json 保留严格逐操作历史的同步成本、清除重复 Sync 前后数据和实机恢复证据；明确首次编码与重复去重，不能拿微基准替换已有 fio/FPGA 表格。

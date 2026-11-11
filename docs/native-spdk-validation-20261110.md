# 原生 SPDK 后端功能回归

> 历史测试快照：本文保留当时的数字、版本与命令。所用 SPDK 实现和旧工具见[历史归档](spdk-archive.md)，复现需使用本文记录的 revision；这些入口不再属于当前产品。

2026-11-10，在 `ac61523` 后的本功能工作树完成验证。版本、二进制和 C 源码摘要、命令与结果见[原始摘要](native-spdk-validation-20261110.json)，完整日志在 `/data1/cpfs-nvme-multidisk-validation-vjtskqc2`。性能比较另行记录，不从功能测试耗时推导吞吐。

实现为纯 Go `fs/backend.SPDK` 客户端连接独立 `native/spdk` 进程，后者直接访问 NVMe bdev。CLI/TOML、setup、维护命令和三个导出共用此后端；启动与盘格式见[使用指导](spdk-archive.md)。

验证结果：

- 全量纯 Go test、vet、build 通过；backend、storage/setup/quota/option 的相关 race 检查通过。
- 两个独占普通 AIO 文件通过坏上传校验、31 秒闲置连接、半上传强杀恢复、成员换序零改盘、拒绝隐式覆盖、跨成员索引容量预留与物理 ENOSPC 后继续提交等七项原生回归。这部分验证格式和协议，不称为 NVMe 直通。
- 原生单盘 `0000:ca:00.0` 完成不可变并发竞争、覆盖/删除期间旧流保留、超过 9 MiB 未知长度上传、源错误和长度错误不发布、列表与身份拒绝；正常重启后重新核验最终对象。
- 持续上传期间对原生进程执行 SIGKILL，重启后 131 个已记录确认的对象全部通过完整 XXH3-128 和大小校验。保留预期断连失败记录；没有重放结果未知的写入。
- 实际原生服务上的 Afero、FUSE Node/Handle、blk 测试通过无缓存重开、备份恢复及错误身份拒绝。
- 另完成内核 FUSE 的 1 GiB、4 文件写入、逐文件 backend fsync、卸载重挂和 CRC32C 全量读回；raw、编码和解压缓存均关闭。

五块已授权测试盘的旧 Ceph/LVM 已清除，NVMe 直通绑定只包含明确 BDF；`/data1` 所在 `0000:cb:00.0` 与系统盘保留。设备准备及驱动/hugepage 记录保存在日志目录。

v1 是固定成员、append-only 的实验格式，删除和替换暂不回收物理空间；不提供单盘故障冗余。启动恢复校验提交前缀结构，GET 校验数据。以上进程强杀测试不能代替断电测试。

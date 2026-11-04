# RAID / EC 实机验证：2026-11-04

本次验证新卷引导、配置挂载和阵列恢复，源代码版本为 `018b2b7`。
原始数据及二进制 SHA-256 见[JSON](storage-arrays-validation-20261104.json)，
复现工具为 [verify-arrays.py](../scripts/verify-arrays.py)。

环境：Linux、真实 FUSE、/data1 的 NVMe XFS（/dev/nvme3n1），所有成员使用隔离的本地目录。
测试目录自动新建，不覆盖已有数据、不格式化块设备、不执行全局 drop_caches。
成员目录位于同一物理 NVMe，这组测试验证数据完整性与恢复流程，**不代表多盘吞吐或硬件拔盘测试**。

每种布局写入相同 8 MiB 文件：4 MiB 随机数据和 4 MiB 重复数据/尾部。
覆盖不可压缩数据保存 raw、可压缩 chunk 保存 gzip 的路径；数据 chunk 编码后合计 4,221,800 字节，
这个逻辑长度不包含阵列校验片和元数据备份的物理占用。

## 全流程结果

| 布局 | 正常挂载/读回 | 移走的成员索引（从 0 开始） | 全新缓存降级读 | 离线修复 | metadata 重建后读写 |
| --- | --- | --- | --- | --- | --- |
| single | 通过 | 无 | 不适用 | 不适用 | 通过 |
| RAID0 | 通过 | 无 | 无冗余，不测 | 不适用 | 通过 |
| RAID1，2 成员 | 通过 | 0 | 通过 | 通过 | 通过 |
| RAID5，3 成员 | 通过 | 0 | 通过 | 通过 | 通过 |
| RAID6，4 成员 | 通过 | 0、1 | 通过 | 通过 | 通过 |
| RAID10，4 成员 | 通过 | 0、2（每对 1 个） | 通过 | 通过 | 通过 |
| RAID50，6 成员，group_size=3 | 通过 | 0、3（每组 1 个） | 通过 | 通过 | 通过 |
| RAID60，8 成员，group_size=4 | 通过 | 0、1、4、5（每组 2 个） | 通过 | 通过 | 通过 |
| EC，4+2 | 通过 | 0、1 | 通过 | 通过 | 通过 |

每个用例实际执行：

1. `new --yes -c ...` 生成配置、初始化新卷。
2. `mount -c ...` 后台启动并等待实际就绪，写入、fsync、显式 backend sync、SHA-256 读回。
3. 正常卸载后移走整个成员目录，包括 superblock；使用新 cache 路径、关闭内存读缓存和 raw 回填重挂，核对全文 SHA-256。
4. 卸载后 `array repair --all` 重建全部可枚举逻辑对象。
5. 保留原 metadata.db 到独立路径，以 backend 自动备份执行 `rebuild`。
6. 再换一个新 cache 重挂，读取原数据、写新文件并 backend sync；卸载并等待 writer 锁释放。

RAID1 用例还验证同卷重复 daemon 挂载返回非零错误，原挂载保持可读。
全部 9 种布局通过，测试结束无自有挂载残留。

## 后端、接口与错误测试

- Local + S3 镜像使用本机 S3 协议服务，校验签名、上传内容校验及条件发布；丢失整个 Local 成员后从 S3 读回并修复。未连接真实外部云服务。
- FUSE Node/Handle、Afero 与 blk 卷共享 EC 读写、无旧缓存降级读取和错阵列拒绝。
- 全布局单元测试覆盖小对象、多 MiB 对象、分片损坏、丢失超出容错能力、严格写失败、并发不可变发布、成员替换和临时文件释放。
- 额外覆盖部分初始化重试、只修好一个对象后的去重完整性、构造失败的成员、整组丢失后拒绝不完整枚举、错误类型凭据隐藏，以及启动超时/失败回收。
- `make install PREFIX=<临时目录>` 验证 compactfs 与 cpfs 相对符号链接；两个入口均可执行。
- 纯 Go 全量 test、vet、build 通过；阵列、引导、daemon 及共享导出相关 race 测试通过。

## 复现

```bash
make build
python3 scripts/verify-arrays.py
# 也可只选部分布局，directory 必须尚不存在：
python3 scripts/verify-arrays.py --directory /data1/cpfs-new-check \
  --levels raid1,raid6,raid10,raid50,raid60,ec
```

原始测试目录保留了配置、日志、原库、移走的成员及结果 JSON，路径见配套记录。
这些小文件组的流程耗时不能换算成持续 I/O 吞吐；
RAID/EC 的 fio、mdtest 与多存储端到端性能仍需另测，现有[性能总览](performance.md)中的数据 I/O 指标有各自的原始测试配置。

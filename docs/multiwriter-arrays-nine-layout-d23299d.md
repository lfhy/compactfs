# 九种阵列布局真实回归（d23299d）

日期：2026-11-23。本文记录干净提交 `d23299db2aac4ce5cebd20105949d1739e25eb1b` 的纯 Go 二进制在隔离 FUSE 目录中依次执行九种布局。该回归证明当前提交的阵列格式、FUSE、编码、同步、降级读取、修复和元数据重建仍可工作；它不是多 Writer 并发阵列安全证明。

## 结果

```bash
python3 -B scripts/verify-arrays.py \
  --binary /srv/compactfs-xfs/disk4/cpfs-src-d23299d/bin/compactfs \
  --directory /srv/compactfs-xfs/disk4/cpfs-arrays-d23299d \
  --levels single,raid0,raid1,raid5,raid6,raid10,raid50,raid60,ec
```

退出码 0，9/9 布局 `passed=true`。数据集为 8,668,228 bytes，SHA-256 `b25de5a679f057202d002b2662e5bc187719773c20073f7dbf04371ee80e5a7b`；每个布局都完成健康读写、`sync`、完整正文校验，随后删除本机元数据 DB 并从 backend 备份重建。

| 布局 | 恢复测试丢失成员 | 降级读 | repaired objects | 元数据重建 | 耗时 s |
|---|---|---:|---:|---:|---:|
| single | — | — | — | 是 | 0.550 |
| raid0 | — | — | — | 是 | 0.599 |
| raid1 | 1 | 是 | 6 | 是 | 0.868 |
| raid5 | 1 | 是 | 6 | 是 | 0.865 |
| raid6 | 2 | 是 | 6 | 是 | 0.898 |
| raid10 | 2（不同镜像组） | 是 | 6 | 是 | 0.838 |
| raid50 | 2（不同条带组） | 是 | 6 | 是 | 0.893 |
| raid60 | 4（两组各两盘） | 是 | 6 | 是 | 0.886 |
| ec | 2 | 是 | 6 | 是 | 0.916 |

所有布局均 `healthy_read=true`、`metadata_rebuild=true`；非 single/raid0 布局均 `degraded_read=true` 且修复 6 个对象。Raid1 还实际验证第二个 daemon mount 被拒绝。

## 产物

- 源码提交：`d23299db2aac4ce5cebd20105949d1739e25eb1b`
- 产品二进制 SHA-256：`4a1ac19144dcca790aca1d2bd99e1a00d6f169941809910d0c139dc54b110959`
- 文件系统：`/dev/nvme0n1`，XFS
- `result.json` SHA-256：`535fd67f374565176a3c582262065d0a0bfffce9be15b067d26b45bfac2dd8f9`
- `run.log` SHA-256：`bf7660c8e38f9fb2dfd3d36fa18bfeaff3987af998ba7d3bde30335ed714d403`
- 原始工作区：`/srv/compactfs-xfs/disk4/cpfs-arrays-d23299d`
- 原始日志：`/srv/compactfs-xfs/disk4/cpfs-arrays-evidence-d23299d/run.log`

## 边界

- 所有阵列成员都是同一 XFS 上的本机目录，不能证明物理磁盘故障、控制器缓存丢失或跨机后端。
- 每个布局只有一个 FUSE Writer 和固定约 8 MiB 数据集；没有并发 Writer、partial stripe 竞争、重建期间写入或 parity 压力。
- 丢失成员通过改名整个 member namespace 模拟，不是拔出/破坏物理设备。
- 未覆盖掉电、torn write、自动成员替换、在线扩容和长期修复压力。
- 该结果只确认九种布局在当前提交上功能兼容，不能替代既有 Array per-object 锁、fencing 和旧 Writer 负控，也不能外推为吞吐。

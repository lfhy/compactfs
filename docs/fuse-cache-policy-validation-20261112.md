# 2026-11-12：本地 FUSE 缓存策略最终验证

clean `e872f6c014ef1637052dbc01cef5bdfe72dbe0f9` 的 29 项上游回归已在 Bbolt/Pebble 完成，合计 **42 PASS、0 FAIL、16 NOTRUN、0 HARNESS_ERROR**。本轮没有 FAIL 或 HARNESS_ERROR；NOTRUN 仍是未完成能力验证的记录。这是新缓存策略的重点复验，未重新遍历完整 generic 809 项。

| 引擎 | PASS | FAIL | NOTRUN | HARNESS_ERROR |
| --- | ---: | ---: | ---: | ---: |
| Bbolt | 21 | 0 | 8 | 0 |
| Pebble | 21 | 0 | 8 | 0 |

逐项状态、耗时、源码摘要和原始结果路径见[机器可读报告](fuse-cache-policy-validation-20261112.json)。[旧完整基线](xfstests-full-generic-20261112.md)和[f053efa 的25项结果](xfstests-fixes-validation-20261112.md)原样保留；NOTRUN 不计作 PASS，也不把这一组结果称为完整 POSIX 认证。后续文档提交不替代上述发布产品的版本。

## 策略与发布验收

本地默认 kernel cached/write-through，Open/Create 与所有子节点共享同一不可变策略；显式 direct 和远端仍为 DIRECT_IO，仅 direct+staging 追加 PARALLEL_DIRECT_WRITES。WRITEBACK_CACHE、KEEP_CACHE 和 direct shared-mmap 不启用。cached 要求 FUSE 拥有数据修改路径；同 core 的外部 SDK/Afero/NBD 或其他挂载修改须选择 direct，元数据 TTL 和跨导出失效协议另有边界。配置 false 不能绕过远端 Gate，见[缓存策略](cache-policy.md)。

root 对发布源码完成全量纯 Go test、vet、build，以及 `COMPACTFS_TEST_FUSE=1` 的 FUSE/storage/setup/service 四包 race，全部退出0。内核回归覆盖两引擎与 staging 开关的 MAP_SHARED 跨 chunk、同页脏 mmap+pwrite、MAP_PRIVATE 同 inode 源 pwrite、msync/fsync 和 core/raw 重开；真实 quota ENOSPC 与即时 EIO 拒绝检查当前/新 FD、size 和持久内容。受阻页故障取消通过独立客户端回收；direct/remote 的 MAP_SHARED 拒绝仍保留。隔离旧产品叠加相同新测试时，Bbolt 无 staging 的 private-source 确定读到旧映射，新策略对应测试通过；该最小回归与整项上游结果分别记录。

发布二进制 SHA256 为 `e690d739e8607317cfa72908d26bdbb753dd1a1a6667d642af013d22eb5894f2`；独立 SDK helper 为 `34ae2b5351290d50b42bb7944b0bd7d2572dcfa073db6f0d286225f036e58936`。验收清单、构建信息与日志的 SHA 由配对 JSON 引用，不能把文档 HEAD 当成这两个二进制的来源版本。

## 上游范围、规模与清理

上游是未修改脚本/预期的 `xfstests-dev d07dca72d2455f4ba8c660ad4c008541ccccb707`。两引擎顺序执行，每例新建自有 TEST/SCRATCH FUSE 卷；SDK helper 使用 Local/raw、4 MiB chunk、backend Sync、无 staging/history/backup，显式 dev/noatime/nosuid。实际五盘 Array 部署是下方独立事件，不能混作这些 SDK 卷。

每项预算600秒，TIME_FACTOR/LOAD_FACTOR保持1、SOAK_DURATION为空；521/522各保留原一百万次操作。工作区为自有256GiB XFS sparse image和loop123，使用私有mount/PID namespace及16GiB/8CPU/2048任务限制。namespace不虚拟化全局sysctl/CPU/keyring；guard与授权VM操作边界保持原完整轮的规则，不宣称缓存或页布局可逆恢复。

| 引擎 | guard before退出0 | guard after退出0 | after completed |
| --- | ---: | ---: | ---: |
| Bbolt | 29 | 29 | 29 |
| Pebble | 29 | 29 | 29 |

bbolt: 没有上述逐例清理或恢复异常；pebble: 没有上述逐例清理或恢复异常。逐例 cleanup_safe/safe_to_continue、helper退出、各代报告与bootstrap/cgroup终态由JSON保留；即使用例完成也不能跳过关闭与残挂载核对。父组历史累计计数不能据此全部归因于本轮或某个用例。配对终态快照只核对用例/helper/namespace，宿主资源的后续释放单独记录。

宿主收尾先复制全部证据，原目录复制前后与副本三份清单均为74,277项、SHA256相同。普通卸载成功后，显式detach返回1；随后独立检查确认loop123已无backing、image无loop关联。原失败记录保留，未据此推断确定的自动释放原因，也没有force或重跑释放脚本。独立恢复再次核对归属与副本，将全部条目恢复至原绝对路径；恢复清单与原清单的SHA256均为 `f3361fecdd3738fe1e739fe60c73269aaa85c91c20a27b44069a9e70245e10f5`，再核对无关联后才删除本次image并停止精确owner unit。

后继释放记录为completed，unit为inactive，原始report仍可按同一路径/SHA访问。`/cpfs`与五块物理盘保持原挂载和配置；收尾后再次核对运行二进制、配置SHA、Bsize4096/Frsize1及原有cron重启条目。释放初始失败、恢复脚本、最终记录与live核对均由配对JSON绑定，不将宿主loop收尾异常算作上游用例失败或隐藏该失败。

## 混合写与长运行用例

f053efa 的344/346在两引擎均失败，原版 mmap-rw-fault 的四轮 standalone 也保留失败；本轮真实状态如下，没有替换旧记录：

| 用例 | Bbolt | Pebble |
| --- | --- | --- |
| 344 | PASS | PASS |
| 346 | PASS | PASS |
| 647 | PASS | PASS |
| 729 | PASS | PASS |

647直接运行原版 `mmap-rw-fault`，729运行其 `-2` 模式，新增的是完整上游整项PASS。它们覆盖原程序的MAP_PRIVATE同inode读写、真实O_DIRECT与源页故障路径；344/346覆盖各自原有的共享映射/pwrite组合。程序和脚本SHA均绑定，不能以其中一种映射的结果代替其他范围。

| 用例 | Bbolt秒 | Pebble秒 |
| --- | ---: | ---: |
| 521 | 243.1314 | 235.1653 |
| 522 | 249.731 | 249.9 |
| 208 | 201.1698 | 201.1588 |
| 323 | 121.3792 | 121.3277 |

208普通成功路径固定运行200秒；323含两段各至少60秒窗口，参数100是线程数，超出cpuset的affinity失败由官方helper允许。两项实际耗时均超过旧120秒预算，不能把旧超时解释为死锁。521/522保留原百万操作；原规模和足够预算共同参与本次验证，耗时不转换成吞吐提升。

| 前置门禁用例 | Bbolt / Pebble | 真实 NOTRUN 原因 |
| --- | --- | --- |
| 003 | NOTRUN / NOTRUN | mount option "noatime" not allowed in this test |
| 020 | NOTRUN / NOTRUN | attr namespace user not supported by this filesystem type: fuse |
| 037 | NOTRUN / NOTRUN | attr namespace user not supported by this filesystem type: fuse |
| 062 | NOTRUN / NOTRUN | attr namespace user not supported by this filesystem type: fuse |
| 192 | NOTRUN / NOTRUN | mount option "noatime" not allowed in this test |
| 457 | NOTRUN / NOTRUN | Reflink not supported by scratch filesystem type: fuse |
| 594 | NOTRUN / NOTRUN | disk quotas not supported by this filesystem type: fuse |
| 690 | NOTRUN / NOTRUN | require <owned-fuse-source> to be valid block disk |

原因表只规范化每轮独有source名称；原始xunit和完整原因仍保留。能力门禁不代表已经新增xattr、reflink或quota等功能。

## 生产更新与独立功能验证

`/usr/bin/compactfs`、`/usr/bin/cpfs` 与 `/cpfs` 已部署上述 e872f6c 产品，记录时 PID3157507。配置SHA保持不变、数据根未替换；preservation marker跨普通卸载重挂读回后删除。实际statvfs为Bsize4096/Frsize1；此处是服务更新，没有实际重启服务器。

live五盘Array的官方 `holetest -f -r -w` 16MiB依次完成zero-filled、posix_fallocate和ftruncate三个阶段，退出0、各0 errors；自有测试目录已删除。独立smoke通过共享mmap/fsync、hardlink/symlink、Unix socket、稀疏截短/seek/溢出拒绝、预分配读零与容量单位。这些是生产挂载的小型功能验证，不是吞吐测量，也不替代上述29项。

## 性能与保留限制

独立f053加policy-only实验为两轮AB/BA、4×256MiB随机文件、1MiB普通写4并发至全部fsync完成，Local/raw4MiB、无staging、4 workers、8CPU、32MiB decoded cache。cached吞吐均值低4.14%，caller+daemon CPU高44.55%，四次重挂全量SHA一致。实验保留backend OS cache、只测短burst，daemon RSS不含内核页缓存；这不是最终e872产品的持续或峰值性能结果。需要吞吐或多入口数据新鲜度时可显式选择direct，并按自身同步边界实测。

早期独立实验的一次Bbolt-staging owner收尾失败仍未解释。当前单元、上游与部署的新结果不抹去该记录，也不声称已定位修复其生命周期原因。原始性能/正确性实验、root验收、部署、holetest/smoke和本轮终态均按路径及SHA保存在配对JSON；没有回填任何历史JSON。

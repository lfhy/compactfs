# native 创建分配水位合并筛选（2026-11-16）

候选在 RAM 提交阶段减少了创建分配和 WAL 字节，但真实 FUSE CREATE P1/P16 的配对吞吐中位为 **−0.0105%/−0.6416%**，均仅 1/3 正向，未达到采前固定门槛，因此不合入。该结果不支持通过本候选缩小当前命名修改的 XFS 差距；主线和生产 `/cpfs` 未变。全部配对与来源见[机器记录](metadata-native-allocator-validation-20261116.json)。

## 改动和正确性边界

现有 Store 的私有 `advanceNextInode` 能力只有 bbolt 实现。隔离候选让 native 也实现它：直接检查已有二进制水位，省掉公共 Get 副本和重复 key 编码；同一原始 frame 内用最新 allocator descriptor 替换较早 descriptor。每次推进仍立即修改私有 AVL 根，不是推迟或跳过索引维护。Get/Range、自读写、冻结快照的所有权保留。

合并仅针对已知 allocator key；普通 Put/Delete 或同 callback 多次修改会切断合并。原逻辑字节/操作预算和 frame 切分仍按完整操作计数，每个完整 frame 都必须独立保有对应水位；不能只在整个 prepare 末尾保存一次，否则恢复可重复分配 inode。未改 WAL 格式、公共 Tx API、队列、定时器、原子发布和 fsync 边界。

V1 的完整微筛失败：两个非 allocator 控制各多 32B/group，超过原定最多 16B。V1 的计划、48 行原结果、补丁及 ELF 全部封存。V2 独立把只在 prepare 组装时使用的操作数计数移到局部变量，不再把它放进每个返回的 preparedBatch；除此之外与 V1 实现及共同测试逐字一致。V2 保留原门槛和固定样本，没有为 V1 改写结果或放宽阈值。

## 组件筛选

每个版本按 B/C/C/B/B/C 固定顺序运行八格、三对，共 48 行；CPU0–7、GOMAXPROCS=8、纯 Go、GOWORK=off。共同 harness 使用捕获的真实 CREATE callback、AVL、frame 编码/CRC、RAM Write 和根发布，并通过公共 View 固定旧根；不含 Namespace 准入/发布、队列、timer、真实磁盘/fsync 或 FUSE。

| CREATE callback 数/group | V2 配对耗时变化 | baseline→candidate allocs/group | WAL B/group |
| ---: | ---: | ---: | ---: |
| 1 | −1.49% | 103→95 | 265→265 |
| 2 | −3.58% | 160→144 | 494→456 |
| 4 | −9.86% | 203→171 | 952→838 |
| 16 | −7.86% | 457→329 | 3700→3130 |

两项其他 CREATE 控制为 −1.76%/−3.72%；random16/Range4 控制耗时 +0.47%/+1.23%，各多 16B/group、对象数不变。V2 通过原联合组件门，但这只能决定进入真实挂载筛选，不能当成产品提速。

普通 `TestNative|TestCreate` 和相关 race 通过，覆盖构造各完整 frame 的 WAL 前缀并重开、Get/Range 所有权、显式 Put/Delete、畸形值、Scope 回退、callback 失败重试和 append/sync 失败 poison。V1 receipt 记载首次新增测试因重试原地压缩 updates slice 而失败，随后改为独立保存完成通道，报告生产实现未因此改变；首版测试源码已被覆盖，首失败 stdout 仅在会话工具输出中，未单独落盘封存，不能用 receipt 文字代替原始证据独立复核。后续通过版本和正式微筛产物保持封存。旧 CREATE benchmark 的共同 verifier 仍要求物理操作流逐项相等，与候选的物理合并不相容；隔离共同 harness 另行严格校验全部非 allocator 操作及顺序、allocator 最终值和旧/新根全键。未改旧 verifier，也没有运行它后忽略错误；若未来采用须先适配。

## 真实 FUSE / XFS 对照

以 `b02c858` 的两个独立冻结工作树统一 `-trimpath -buildvcs=false` 构建。baseline 产品 ELF SHA `e5bf5d49f460c13fe031164e62aa0b98349396d0001ec4e25e7ccbad23499401`，candidate 为 `cd6d4d1f3a23434e4a81b53f9b6365a37f17a794ff50a7d25d53ea38c94ff7be`。baseline 1548、candidate 1550 项源码清单事后全部重算；只有 `native_allocator.go`/测试和 `native_queue.go`、`native_tree.go` 不同。每代 `/proc/PID/exe` SHA 均匹配对应 ELF。

主机 Xeon Gold6336Y、Linux6.12、Go1.26；同 `/data1` 的 `/dev/nvme3n1` XFS，每格新建独立卷/目录，50,000 次。raw/4MiB、本地 native、writeback/staging/history/backup 关闭，独占元数据缓存1h、default_permissions/noatime/默认PLUS保留。宿主页缓存不全局清除；完整准备和属性检查在计时外。daemon/helper 继承 affinity0–95，没有预留 CPU，GOMAXPROCS/GODEBUG 未设置，未由 affinity 推断实际运行时 P 数。

helper 保留逐项名字构造、延迟采样和 CREATE-close；三个固定轮次内交错 AB/BA，每对一侧插入同形状 XFS 控制，位置轮换。目录 fsync 在 API 时钟外，之后核验队列/错误并普通卸载、原卷无 reseed 重开。该 50k/native 矩阵与另轮 30k/bbolt 缓冲池矩阵数据集不同，不能用两轮绝对速率当成引擎 A/B。

| 操作 | 并发 | baseline 中位 ops/s | candidate 中位 ops/s | XFS 中位 ops/s | 配对变化中位 | 正向配对 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| create-close | 1 | 15,994 | 15,613 | 70,429 | −0.0105% | 1/3 |
| create-close | 16 | 21,782 | 21,184 | 73,711 | −0.6416% | 1/3 |
| unlink | 1 | 35,157 | 33,427 | 100,550 | +1.8808% | 2/3 |
| unlink | 16 | 34,776 | 30,937 | 64,097 | −0.9043% | 0/3 |
| rename | 1 | 17,009 | 16,305 | 87,036 | −0.6578% | 1/3 |
| rename | 16 | 19,375 | 20,136 | 62,688 | −0.6789% | 1/3 |

配对中位不是组中位之比。采前固定门为 CREATE 每格配对中位≥2%且至少2/3正向、控制格配对中位不得低于−2%，任何正确性/资源失败均拒绝。CREATE 门失败，控制门通过，不追加轮次追正。三对不能建立稳定置信区间；例如 CREATE P16 首对 +11.12%、后两对负向，unlink P16 末对 −11.04%，均完整保留，不能只选正值。

36 个 FUSE 样本 180 万次修改，18 个 XFS 控制 90 万次，全部零错误；名称、数量、inode、普通类型、0644、size=0、Nlink=1 及 rename 前后 inode 全量核对通过。72 代 daemon 均普通卸载、进程退出0，没有单独观测 ServeDone。FUSE 最短 API 窗口1.396s、XFS0.492s，目录 fsync 时间另记。普通重开不代表断电验证；本轮没有完整根测试、完整 xfstests 或生产部署。

证据根为 `/data1/compactfs-native-allocator-v2-screen-3tdbd2_5`，已复制保存两版组件原始记录。正式 `formal/report.json` SHA `900951af2993192b651f9cbae2b71eb9c050f6b24f6eaace07775958f0869a95`。计划、补丁、微筛、资格测试、构建信息、派生复算与资源收据由机器记录绑定。生产文件/配置及 `/cpfs` 守卫一致，自有 PID、挂载、socket 无残留；全面达到 XFS 的目标仍未完成。

# SetAttr 通知精简与长窗口对照

干净提交 `c4e7e5f3eb9961de48949a02aec603d3a318a0d1` 对直接挂载的具体 `*core.FileSystem` 省去 SetAttr 额外属性通知，保留 active/epoch 和回复 TTL0；未知、自定义及包装 Access 保持原通知。入口和失败边界见[缓存契约](metadata-kernel-cache.md)。[配对 JSON](metadata-setattr-validation-20261113.json)绑定本轮源码、二进制、逐组样本、失败尝试及审计。

这一步提高了 chmod 吞吐，仍未达到 XFS。此前[读缓存及完整修改矩阵](metadata-kernel-cache-validation-20261113.md)属于 `b14a15e` 的短批次测试，数值保留，不用本轮结果替换。

## 同卷长窗口结果

2026-11-13，旧版 `b14a15e` 与新版 `c4e7e5f` 使用同一自有 FUSE 卷，正常关闭后切换二进制和缓存开关。所有条件均有 100,000 个空文件；原生 XFS 位于同一 `/data1` 下等深度、等字节长度的兄弟路径。修正了此前 cache-off 缺少宽目录工作集的问题。

每个完整 pass 改完 100,000 项，权限在 0600/0644 间交替；每样本至少两个 pass，并在完整 pass 结束后达到至少两秒。主三条件用三轮 Latin 顺序；off 控制另用 AB/BA/AB 顺序。共 18 个主样本和 12 个独立控制，10 组各三轮，中位数如下，单位为操作/秒。

| 条件 | 并发 1 | 并发 16 |
|---|---:|---:|
| 旧版，缓存启用 | 60,881 | 157,548 |
| 新版，缓存启用 | 69,831 | 173,370 |
| 新版相对旧版 | +14.7% | +10.0% |
| 原生 XFS | 429,292 | 2,673,951 |
| 旧版，缓存关闭控制 | 38,285 | 116,976 |
| 新版，缓存关闭控制 | 38,213 | 114,958 |

新版主对照为 XFS 的约 16.3%/6.5%，修改差距仍大。缓存关闭控制分别为 -0.19%/-1.73%，没有同样的提升；不可把这一观察写成全部负载均提速。off 使用一秒目录项 TTL，每样本额外约 200,012–200,045 次 LOOKUP、5–12 次 GETATTR；on 的计时区间这两项均为零。两种缓存机制不同，不能把 on/off 速度差全部归为通知成本。真正评估本步的是相同缓存策略下旧版和新版的对照。

配置为 bbolt、raw、4 MiB chunk、4 个写 worker、4 个读 worker、32 MiB 读缓存，无 staging/history/backup，cached/write-through，默认 PLUS，backend sync 模式；CPU 亲和 0–7、`GOMAXPROCS=8`，没有独占 CPU。完整 Lstat 和强制 statx 预检后等待 1.25 秒。空文件负载不衡量压缩或数据传输。

计时仅含 chmod API 接受，诊断前后快照、全量校验和后续目录 fsync 分开。不是逐文件持久化吞吐；关闭重开校验也不能称为崩溃或断电证明。各样本 pass 数不同，实际次数保留在 JSON；不能和旧 5,000 项短窗口直接换算。

## 校验、失败与收尾

30 个正式样本共 25,600,000 次 API 操作，全部完整校验成功，所有 API 窗口不少于两秒。94 行原始结果包含预检、复位和快照，不能全算吞吐样本。每代核对全量文件字段、时间及摘要，26 代 FUSE 正常关闭并核对重开；没有遗留自有挂载、进程或 socket，生产 `/cpfs` 二进制、配置与挂载未变。

首次工具尝试在一个 400,000 操作样本的计时后强制 statx 校验收到 EINTR，保留原退出失败及此前五个通过样本，不计入新矩阵。旧尝试累计 7,200,000 次 API 操作不是本轮 PASS 数。新工具仅为直接 unix.Statx 校验增加最多 16 次调用、15 次 EINTR 重试，其他错误不重试；未给 chmod 增加应用层重放。各条件相同的 Go os.Chmod 标准库内部 EINTR 行为保持原样，不能据此声称底层系统调用绝不重试。成功后返回、重试耗尽及 EIO 均有普通/race 小验证；新正式运行实际 statx EINTR 重试为零。

代码正确性有三个元数据引擎的 24 个新真实内核场景：晚到的 chmod/chown/utimens/truncate 属性回复、引擎提交前 EIO，以及已有 pending size/time 在 flush EIO 后保持不变。门控位于 raw、引擎及 backend 层，Access 保持具体 core，避免只测试包装类型的旧路径。chown 使用当前 UID/GID，不能替代身份权限矩阵。相关旧缓存并发/目录/mmap race 同时通过。自定义 Access 的协议测试覆盖提交后 EIO，确认仍保留预通知。

纯 Go 全量 test/vet/build 与相关 race 通过，742 个 Go/mod 文件和最终提交逐字节匹配。fixture 在服务未 join 时跳过 core/engine 关闭；正常关闭路径实测通过，未故意制造未 join 服务。干净产品 SHA-256 为 `40b8974bc77ab2f788de3936d4e6a6864cdb0eaa77b86f762ec19610a3932bd0`，旧版为 `6d250593ee82fd2da0c8fa2fcd5aa3956fa955d441889f30c22b19344926ea29`。

此前 84 个轻量 xfstests PASS 是 `b14a15e` 的单独证据，本步骤没有重新执行该集合，不称新版完整 xfstests 通过。本轮也不证明 create、rename、unlink 或其他内核版本已达标。源格式为 schema7，未将此二进制部署到现有 schema6 生产卷。

原始成功证据位于 `/data1/compactfs-chmod-same-volume-v2-0yh27n5h`，旧失败尝试位于 `/data1/compactfs-chmod-same-volume-ajjqs4av`；完整路径、SHA、计时计数和独立复核见配对 JSON。

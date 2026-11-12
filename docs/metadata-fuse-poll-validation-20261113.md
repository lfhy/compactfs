# FUSE 短窗口读取轮询验证

本轮不把轮询原型接入产品。20µs 轮询的 P1 中位吞吐提高约 10%，但逐轮不稳定，
每操作 CPU 成本超过原版的 2.5 倍，P16 反而回退。主线继续使用官方 Go-FUSE
v2.12.1 的阻塞读取；达到 XFS 的整体目标尚未完成。精确轮次、CPU 和证据 SHA
见 [JSON](metadata-fuse-poll-validation-20261113.json)。

原型在外部 v2.12.1 副本中一次性启用 O_NONBLOCK：EAGAIN 时最多短暂轮询，随后
用 100ms ppoll 等待。每轮释放并重新取得 RawConn.Control 的 FD 引用，EINTR
不重置自旋期限；沿用原请求预算、reader、FORGET 反压与普通卸载。默认禁用时
仍走原阻塞分支，没有新建 stop/wake 框架或修改产品 CLI。

| RAM chmod 三轮中位 | P1 次/s | P16 次/s | P1 CPU-s/百万次 | P16 CPU-s/百万次 |
|---|---:|---:|---:|---:|
| 原版 stock | 92,491 | 445,128 | 8.073 | 14.158 |
| 非阻塞等待 poll0 | 86,045 | 402,740 | 19.711 | 16.740 |
| 增加 20µs 轮询 poll20 | 101,791 | 426,895 | 20.499 | 16.288 |
| 配对 XFS | 462,436 | 2,548,292 | 2.179 | 2.680 |

poll0 吞吐比 stock 低 6.97%/9.52%。poll20 为 +10.05%/−4.10%，CPU 成本增加
153.9%/15.0%；其 P1 逐轮变化为 −5.93%/+11.33%/+10.32%，不能称稳定提速。
CPU 包含 helper 与 daemon 的所有线程 user+system 时间，XFS 只有 helper。

每个 daemon 另做五秒空闲测量：stock CPU 约为单核的 0.0037%，poll0/poll20
约为 0.0875%/0.0820%；自愿上下文切换从 2.8 次/s 升至约 372/319 次/s。
空闲期间属性请求计数未变。短期不持续忙等并不代表没有唤醒代价。

四个条件、P1/P16、三轮轮换共 24 个正式样本；不是完整平衡的四条件 Latin 设计。
同 100k 文件和整 pass helper、0600/0644 交替、每窗至少两秒和两个 pass、
CPU0–7/GOMAXPROCS8、原 TTL；RAM Node 业务和 whole-pass 循环字节不变。
共享 helper 只在 API 时钟外增加 RUSAGE_SELF；daemon 通过原 HTTP 快照前后
观察，包含少量诊断成本，不能声称严格只计 API 区间的 daemon CPU。

新增依赖侧边界测试普通版与三轮 race 通过，覆盖默认分支、中断、竞争读、断连、
关闭引用和预算归还；100ms 是等待周期，不是严格关闭时限。32 文件 smoke 共十个
样本，包含 patched-disabled；该条件没有混成第五个正式性能条件。

全部正式和 smoke 样本正常/forced-fresh 字段及名字验证通过；计时内 RAM
LOOKUP/GETATTR 为零，SETATTR 数等于 API 操作数。9 个正式、4 个 smoke daemon
均普通卸载并退出，无 PID/socket/mount 残留，冻结源码及生产 `/cpfs` 未改变。

这是外部修改依赖的无持久化 RAM 参照，不是产品 core/WAL 性能、同持久语义
比较或数学上限。没有发布 fork、修改产品依赖或部署；此前的主线和
[其他成本对照](metadata-fuse-cost-validation-20261113.md)保持原结论。

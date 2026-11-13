# Inline reader RAM 诊断：未达门槛（2026-11-13）

外部原型删除 go-fuse 的备用 reader 启动，让初始 loop 直接处理请求。12例、600万次 RAM 属性修改均成功；P1吞吐配对中位提升7.10%，P16下降29.24%，未通过筛选门槛，不引入产品。完整12行、CPU/上下文切换、全部配对及冻结引用见[机器报告](metadata-fuse-inline-reader-validation-20261113.json)。

## 条件与结果

两条件使用相同 NodeFS/ramNode、Getattr/Setattr、Context、每inode锁及helper，依赖基于官方go-fuse v2.12.1，仅外部 `fuse/fusefd.go` 删除备用reader启动。它同时改变读者、handler并行和缓冲预留；stock loop能够复用，不能把差异归因为每请求创建goroutine的成本。两边仍是单FD、阻塞读取，不是netpoll、自旋或clone实验；FD快照也不代表实测goroutine数量。

固定daemon/helper GOMAXPROCS=8、CPU0–7、十万文件、Entry/Attr TTL1小时、SetAttr wire TTL0。三轮AB/BA/AB（合起来ABBAAB），并发先后1→16/16→1/1→16；每例至少2秒且两个完整pass，最短2.01257秒。正式600万成功API、0错误、额外SETATTR为0，没有替换或补跑样本。另4个32文件smoke仅作功能资格。

| 并发 | stock ops/s中位数 | inline ops/s中位数 | 三轮配对吞吐变化 | 配对中位 |
| --- | ---: | ---: | --- | ---: |
| 1 | 92,107 | 98,647 | +6.35% / +9.17% / +7.10% | +7.10% |
| 16 | 431,909 | 305,976 | −29.64% / −29.24% / −29.16% | −29.24% |

门槛要求至少一个并发每轮提升≥10%、另一并发每轮不低于−3%，且混合观察CPU/op每轮增幅≤10%。本次吞吐门槛失败、CPU门槛通过。P1混合CPU/op三轮为−10.18%/−12.01%/−9.22%，P16为−51.88%/−51.22%/−50.76%；配对中位分别−10.18%/−51.22%。helper是API邻接RUSAGE_SELF，daemon是较宽HTTP观察窗口，其和不是精确API/syscall CPU。JSON分开保留这两类CPU及上下文切换，不将减少CPU等同端到端提速。

## 正确性边界与清理

这种串行控制即使通过吞吐门槛也不能直接采用：handler阻塞时不能继续及时读取INTERRUPT/ENODEV，等待取消或后续NotifyReply的操作存在死锁风险。本轮只运行短RAM属性handler，没有用阻塞工作负载实证这些风险，也未覆盖payload、splice、retrieve、IOCTL、完整cancel/abort、非Linux或产品全回归。

6代正式+2代smoke均普通卸载、Serve join后最终报告、进程wait=0，HTTP按原共同程序退出；自有PID/socket/mount无残留。字段预后验、普通及forced-fresh读取、digest连续性、冻结源/ELF及生产文件/挂载守卫通过；产品源码、生产文件及原始结果未改。执行授权记录是parent授权，不冒称独立审查。

本轮无XFS，不与[受污染GMAX探索](metadata-fuse-gmax-exploration-20261113.md)、[netpoll](metadata-fuse-netpoll-validation-20261113.md)或[directRaw](metadata-fuse-direct-raw-validation-20261113.md)混合分母；三个配对不构成统计显著性或数学上限证明。

外部根 `/data1/compactfs-fuse-inline-reader-mwuuu7r9/ram-control`；raw SHA `efa0a7a27a59d3489e573180d03a42c0d7cf0aa38ec85a952e8815510e757e2a`，summary SHA `08d3d1de91dbb44d3edc3b9981ffc82941e76f7040b487c985a78b649194e781`。补丁、source freeze、ELF、资格与正常清理receipt的完整SHA见JSON。

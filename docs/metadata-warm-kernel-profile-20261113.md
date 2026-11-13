# 热缓存 stat 的内核路径采样

2026-11-13 在现有机器完成八个完全预热的 stat 周期采样窗口，共 145,464,320 次成功操作。四个 FUSE 窗口仍无 LOOKUP/GETATTR 等六类元数据请求，调用栈同时实际出现 FUSE 内核权限、dentry 和属性缓存检查。**这些热读没有进入 Meta；本轮没有找到可保持现有语义、又跳过上述内核 hook 的 mount/init 开关。**

这是定位结果，不是提速或目标达成结论。XFS 的吞吐差距仍以[未加采样器的三轮 36 窗](metadata-warm-read-validation-20261113.md)为准；本次单样本的时间和周期不替代吞吐对照，也不能把 FUSE 函数的周期占比直接等同于全部差距。[证据 JSON](metadata-warm-kernel-profile-20261113.json)保存逐窗质量指标与外部证据哈希。

## 采集范围

采样产品固定为干净 `194c791`、SHA256 `1f09b31fbd719eea590575c3217c9314656d6480f7d3ab2d9d2b6a1d5fa7504b`；helper 固定为 `78abb4f` 的 `9dc51dc792da9adbbe90c09ac6f7e2b5c8dffdcd1082f9bb51f4790e79120357`。这不是包含 child 所有权修复 `33bea25` 的当前 HEAD 全矩阵。两份 ELF 没有重建，历史报告的数据卷也没有重新打开。

本轮在 `/data1` 同一 XFS/NVMe 上新建两个独立的十万空文件目录，0644、Nlink=1、相同 UID/GID、同形路径。热点从同一宽目录取前 1024 项。native 使用 raw/4 MiB、local worker、4 写/4 读 worker、32 MiB 读缓存、write queue 32、backend sync，无 staging/history/backup；FUSE 为 cached/write-through、默认 PLUS、default_permissions、noatime、独占内核元数据缓存 1h，与之前对照一致；此模式要求该本地挂载是唯一修改入口，不适用于多 writer 或远端缓存一致性。

双方 CPU 亲和 0–7、GOMAXPROCS=8；只有 helper 设置 `GODEBUG=asyncpreemptoff=1`。没有 CPU 独占或全机清缓存。每窗先完整校验十万项成员及 inode/type/mode/size/nlink/UID/GID/三种纳秒时间，再做一次完整 Info 遍历预热，暂停为零；窗口后再次逐项校验。固定次数沿用上一轮，每个 API 窗口均超过三秒，没有重试、延长或补挑。

perf 与宿主同为 `6.12.0-211.73.1.el10_2.x86_64`，固定 `cycles`、299 Hz、frame-pointer callchain，直接启动既有 helper 并继承线程事件。采样包含 helper 启动、路径准备、Go runtime、API 和输出；没有 attach daemon，也没有 offCPU 采样。实际 COMM exec、PID/TID 与 DSO 路径均核对。下表分母是去掉 env 启动样本后的各自 helper event-period 总和，不是墙钟百分比或系统总 CPU。

## 观察结果

`fuse_* self` 仅指采样 IP 落在 FUSE 内核函数的周期；inclusive union 则是调用链含 FUSE 内核函数的样本并集，每个样本只计一次。两者有包含关系，不能相加；也不能把不同系统的百分比相减当作精确额外成本。

| 查询 | P | FUSE helper 核态周期 | XFS helper 核态周期 | FUSE 内核 self | FUSE 内核 inclusive union |
|---|---:|---:|---:|---:|---:|
| hot1024 | 1 | 76.53% | 74.04% | 2.41% | 4.56% |
| hot1024 | 16 | 72.17% | 72.20% | 3.36% | 4.99% |
| wide100k | 1 | 74.18% | 74.11% | 9.13% | 11.19% |
| wide100k | 16 | 73.85% | 71.58% | 8.48% | 10.37% |

实际栈中可见 `newfstatat → vfs_fstatat/vfs_statx → filename_lookup/path_lookupat`，以及 `fuse_permission`、`fuse_dentry_revalidate`、`fuse_getattr`、`fuse_update_get_attr`、`fuse_allow_current_process`。共同 VFS 路径如 `__d_lookup_rcu`、路径解析、属性复制、权限检查和 syscall 进出也占有周期。这里只确认路径及采样成本，不能把所有共同路径或全部差距归因于一个 hook。

官方 Linux v6.12 的 [cached getattr 分支](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L1300)在缓存有效时使用 `generic_fillattr`，不发送请求；[FUSE permission](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L1525)和 [d_revalidate](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L195)仍检查本地状态。相比之下，[inode_permission 的 IOP_FASTPERM 分支](https://github.com/torvalds/linux/blob/v6.12/fs/namei.c#L463)说明 XFS 没有自定义 permission hook 时可走的路径。这些源码解释了零 RPC 与实际符号同时出现；宿主只有对应 vendor 构建头，不能声称官方 v6.12 与 vendor 实现逐行一致。

当前已用长 TTL、noatime 和内核权限检查。PLUS/AUTO、异步读取、NO_OPEN 和数据缓存协商不会替换这些 cached-stat hook；关闭权限检查、改变 allow_other 或强制 DONT_SYNC 会改变语义，本次没有采用。结果不证明任何实现都不可能更快，也不证明某函数是全部差距的主因。

## 质量与关闭

共 51,570 个 helper 样本，另有 8 个 env 启动样本被明确排除。八份报告均无丢样，脚本周期总和、perf report event count 和 self 行周期总和一致。每窗未解析 self 样本数依执行顺序为 0/0/4/4/1/1/2/3；仍有含未解析栈帧的样本，最大观测栈深 28–37。lost=0 不代表所有栈完整。热点 P1 的单个 FUSE 函数只有 4–7 个 self 样本，不适合估计细函数精确占比或统计显著性。

四个 native 窗口的六类协议增量全为零。邻接整次 perf+helper 调用的 daemon CPU 为 0/0.01/0/0.01 秒；XFS 对应字段为 null。utility RUSAGE 包含 perf 与后代，不能叫 helper-only 或 API-only CPU；VmHWM 是代际累计值。本轮没有锁等待、阻塞时间或 offCPU 占比证据。

42 对命令日志、22 次完整字段校验、八份 perf.data、801 项输入绑定和两个生产文件由独立检查核对；采集阶段 368 项、离线阶段 225 项检查均通过。这些是证据核对项，不是额外文件系统测试用例。native 经 seed 普通关闭、全新 measurement、全新不 reseed 最终校验三代，均普通 umount、stock Wait 和 process wait=0；没有显式 ServeDone 或断电模拟。XFS 只做 owned 目录和新 helper 验证，没有重挂宿主文件系统。所有 owned PID/session/socket/mount 已退出，生产文件和 `/cpfs` mountinfo 未变。

一次离线 `perf script` 请求了没有记录的 CPU 字段而返回 255，失败日志保留；后续只删除该不可用输出字段重新解析同一 perf.data，没有重采工作负载。首次/冷宽集、首次 PLUS、命名修改吞吐和完整 xfstests 均不在本轮范围。证据根为 `/data1/compactfs-warm-perf-plan-vryqk9xx`；后续产品优化仍需在对应实际负载下独立验收。

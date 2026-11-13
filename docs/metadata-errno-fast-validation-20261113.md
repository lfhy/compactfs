# RequestErrno 精确状态快速路径：2026-11-13 验证

采用 V2 的局部错误转换优化：先返回 nil 成功，再直接处理精确 `syscall.Errno`；完整错误映射与取消语义保持不变。V2 通过七项 RAM 微基准门槛及预设真实 FUSE 非劣化门槛。四个正式 cell 的配对吞吐中位数约为 +1.58%、+0.02%、+0.59%、+0.09%，含四个负向配对，不能称稳定 P16 提升；同轮 XFS 仍快约 2.10–4.61 倍，整体目标未达。[机器报告](metadata-errno-fast-validation-20261113.json)保留全部十组微基准、36 窗口、12 个 C/B 配对及证据 SHA。

## 语义、身份与所有权

唯一运行时改动在 [core/errors.go](../fs/core/errors.go) 的 `RequestErrno`。nil 返回 0；精确 `syscall.Errno` 直接返回，但请求 context 健康时的 EINTR 仍映射 EIO，防止内核重放不可恢复的内部取消。当前请求已取消或超时时，精确 EINTR 仍为 EINTR。wrapped/custom/非可比较 error、`*syscall.Errno` 与自定义 errno 类型仍走原有顺序；quota 等哨兵优先级不变，wrapped 0 不冒充 nil。

不新增持有状态、句柄、FD、goroutine、缓冲或锁；不改 owner/pin、prefence/TTL/DAC、修改重试、KV/WAL、准入或同步确认。FUSE/Afero/blk 与远端适配器继续使用公共 core 映射，无新配置或依赖。

两树基于 `d7ce59cb0149a26a071d9f975bf8499ff12f8ad4`，760 个 Go/mod 输入只在 `errors.go` 不同，共同测试和 benchmark 字节相同。CGO=0、GOWORK=off、Go 1.26、`-trimpath -buildvcs=false`；以冻结源及实际 ELF 绑定，不把测量时未提交候选称为干净 release。基线 ELF `a7ff4ddd973851c95f3d18ce13e281b234374b15ffcf739d66556084fa2ec26b`，V2 ELF `08f1e4292aea113620fbc850b42e55b9dac4bcd50a439cb8b217e231ac0ea00a`。主工作区已采用并核对 760 个输入，新增测试普通/race 各 75 叶、83 PASS 事件，纯 Go 构建产物与测量候选相同；最终 760 输入、两个生产文件及 /cpfs 原始 mountinfo 守卫也通过；测量与主工作区复验均发生在提交前，以冻结源和 ELF 绑定；采用提交可从本报告的 Git 历史定位，未部署。

## V1 保留与 V2 功能资格

V1 只有 typed shortcut：RawZero 配对耗时中位下降 99.39354%、8B/1alloc→0，但 Nil 回退 +12.40351%，因此未采用、未进入正式矩阵。V2 独立增加 nil 前置返回，原 V1 源、ELF、微基准和失败记录保留。

V1 首次 mounted 驱动未正确沿用 Go 缓存，stderr 有依赖下载；180 秒后强制结束，子进程 exit −15，**0 个测试叶**，不能计为内核回归通过或产品失败。修正缓存绑定后的第二独立 attempt 普通/race 各 21 叶通过。V2 没有此重试。

V2 全仓普通测试 2186 叶 PASS、27 测试 skip，另 11 包无测试而 package skip；core/FUSE race 469 叶 PASS、25 skip。新增错误契约共 75 叶，包含三种 context、raw/wrapped/joined/custom/非可比较及 exact-type 边界；它们已包含在上述总数内，不重复相加。全仓 vet、两产品构建均通过，输入无变化。

V2 实际 mounted 普通/race 各 21 叶、27 PASS 事件、0 skip/fail，覆盖三引擎 create/read-after-write、失败 flush 属性、两引擎 open-unlink/目录替换及 mmap 取消。`TestMountedMmapFaultCancellation` 有意对自有夹具执行 `MNT_FORCE|MNT_DETACH`；不能把整组称为全部普通卸载。驱动终值自有 session/mount/TMPDIR 清空，生产挂载/hash 不变。这是选择性回归，不是完整 xfstests。

## RAM 微基准

六个独立进程 B C C B B C，每个完整十组，`-test.run=^$ -test.bench=^BenchmarkRequestErrnoStatus$ -test.benchtime=300ms -test.count=1 -test.benchmem`；CPU 0–7、GOMAXPROCS=8、默认 GC。错误对象/context 在计时外准备；只测转换，不测 FUSE、存储或整个 daemon 的分配。

| case | ns/op 组中位，B → C | 三轮配对时间变化中位 | B/op / allocs/op，B → C |
| --- | ---: | ---: | ---: |
| Nil | 9.453 → 2.219 | -76.50366% | 0/0 → 0/0 |
| RawZero | 419.4 → 2.743 | -99.34783% | 8/1 → 0/0 |
| RawEIO | 422.1 → 2.738 | -99.35205% | 8/1 → 0/0 |
| RawEINTRHealthy | 27.09 → 3.619 | -86.65559% | 0/0 → 0/0 |
| RawEINTRCanceled | 419.2 → 28.55 | -93.18941% | 8/1 → 0/0 |
| RawEINTRDeadline | 421.9 → 28.75 | -93.18074% | 8/1 → 0/0 |
| WrappedZero | 508.5 → 503.1 | -1.08140% | 8/1 → 8/1 |
| WrappedEIO | 507.3 → 504.1 | -0.63079% | 8/1 → 8/1 |
| WrappedEINTRHealthy | 35.66 → 36.55 | +2.49579% | 0/0 → 0/0 |
| JoinedQuotaErrno | 97.33 → 97.9 | +0.58564% | 0/0 → 0/0 |

七项预设门槛全部通过：RawZero 配对耗时下降 ≥50%，每次候选 0B、0alloc；Nil 配对中位不回退；三个 `Wrapped*` control 各不回退超过 5%。`WrappedEINTRHealthy` +2.49579% 和 `JoinedQuotaErrno` +0.58564% 保留；后者是报告 control，不额外改成第八道门槛。组中位数之比不替代三对比值的中位数。独立微基准核对 86/86 PASS。

## 同盘真实 CREATE 与 UNLINK

一次六 case、12 窗口校准从 N=32768 按预定 6 秒目标得到共同 N=674816，之后固定，不因短窗或结果补样。正式 B/C/XFS × P1/P16 × 三轮，18 case 各含一次 CREATE 与一次 UNLINK，共 36 窗口、24,293,376 成功、0 错误；最短 6.363595477 秒，全部 ≥5 秒。没有正式失败替换、续测、重试或附加 profile。

每 case 独立新卷/目录、十万文件稳定基集及 674816 个新空文件；CREATE 先空目录预检，路径与 worker 就绪在时钟外，不预热各目标 negative。每个名字一次 Open/Close，随后同名文件每个一次 unlink syscall，不重试修改。P1 顺序 ABX/BXA/XAB，P16 XBA/AXB/BAX，三轮 P 块为 1→16、16→1、1→16；不称完全平衡顺序。

native/raw/4MiB、local workers4/read4、read cache32MiB、write queue32、backend sync、无 history/staging/writeback/backup；独占内核缓存 1h、cached I/O、default_permissions、noatime、默认 PLUS。所有 helper 统一 `asyncpreemptoff=1`，daemon 原环境、GMAX8/CPU0–7/默认 GC；affinity 不等于独占 CPU。XFS 是同 `/data1` 的六个新 owned 目录，不卸载宿主文件系统。

| 操作/并发 | B ops/s 中位 | C ops/s 中位 | XFS ops/s 中位 | C/B 配对变化中位 | mixed CPU/op 配对变化中位 | XFS/C 配对中位 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| create-P1 | 17,410.60 | 17,686.40 | 81,238.89 | +1.58407% | -3.71325% | 4.61373× |
| create-P16 | 19,990.51 | 19,994.77 | 70,299.22 | +0.02132% | -2.22548% | 3.42108× |
| unlink-P1 | 34,459.66 | 34,586.92 | 105,562.52 | +0.59026% | +0.10072% | 3.03588× |
| unlink-P16 | 30,266.43 | 30,228.78 | 63,586.26 | +0.09390% | -0.47777% | 2.09891× |

| cell | 第 1 / 2 / 3 轮 C/B 吞吐变化 |
| --- | ---: |
| create-P1 | -1.61632% / +8.12359% / +1.58407% |
| create-P16 | +5.45816% / +0.02132% / -1.23580% |
| unlink-P1 | +0.90532% / +0.59026% / -0.13119% |
| unlink-P16 | +1.73803% / +0.09390% / -1.04654% |

门槛在采样前固定为：**每个 cell 配对吞吐中位 ≥−2%、mixed CPU/op 配对中位 ≤+5%、全部窗口 ≥5 秒及完整性/资源守卫通过**。这是小 CPU 转换优化门槛，不是此前“每对至少 +3%”门槛。全部通过支持本步采用；三对混合符号及近零 P16 变化不证明稳健端到端提速。

## 确认、CPU 与证据边界

API 时钟不含准备/预检、目录 fsync、完整后验和跨代重开。真实 Fsyncdir→SyncMetadata→Engine.Sync 保留；CREATE 后普通卸载、stock Wait 与进程 wait=0 关闭 owner/异步释放，再换新 daemon 执行 UNLINK，最后 fresh daemon 无 reseed 核完整 base/名字缺席。present/Info 与 normal+FORCE statx 校验字段范围按既有 helper 保留，digest 只在同 case 跨代比较，不要求跨文件系统 inode/time 相同。

正式 36 个 native 代均普通卸载并进程 exit0；这是 stock Wait，未显式观察 ServeDone。六个 XFS 目录由新 helper 后验，不是宿主 remount。198 个 utility 命令、396 个日志文件及 36 个 daemon 日志、3277 个绑定与两个生产文件守卫通过，终值自有 PID/SID/socket/mount 清空；独立核对 587/587、root 17/17 PASS。

native mixed CPU/op = `(helper 邻接 API 的 RUSAGE user+system + daemon Δticks/CLK_TCK) / succeeded`，保留 observer、异步工作和 tick 量化范围；不是精确 API-only CPU。XFS 只有 helper CPU，daemon/mixed 字段为 null，不作等范围 CPU 总量比较。这里没有 CPU profile、函数成本归因、断电恢复或完整 xfstests 验证，也不能外推所有数据/缓存配置、当前 HEAD 全矩阵或数学上限。

核心原始证据：正式 raw SHA `0bcc664481f1067fc72fcd28a20a4ceae767c486b3534145b6d936c767f51471`；summary SHA `f77f458e7072469afa8e238105ab6b770feb83729e87317df76900a886b46499`；独立终态 SHA `dab430f11298feaa378fd8c8d2d39685f93f590d8c8d1af81e068954f8c12746`。外部根为 `/data1/cpfs-errno-v2-fuse-90n2utop`；V1/V2 根分别为 `/data1/compactfs-errno-fast-ofm2jvh2`、`/data1/compactfs-errno-v2-k8r8ryae`。[机器报告](metadata-errno-fast-validation-20261113.json)逐项保存 plan、源/patch、QA、失败记录、micro、正式与主工作区复验的实际路径和 SHA，无需复制完整绑定清单。更多历史范围见[性能索引](metadata-performance.md)。

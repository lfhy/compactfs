# 父目录请求归属诊断：2026-11-13

本次小样本把四个 CREATE/UNLINK 窗口中的 **2368 个 GETATTR 全部绑定到实际修改的 job 父目录**，其中 2346 个回复输出 3600 秒 TTL，22 个输出零 TTL。此证据不支持以收窄全局 stamp 为主要手段解决这组请求；保留 parent prefence。它是请求归属诊断，没有优化采用、吞吐或同轮 XFS 结论。[机器报告](metadata-parent-request-trace-20261113.json)保存精选计数、解析修正历史和实际证据 SHA。

产品基于干净 `14841fb5740c7098a27785a472f71412f7f80289`，760 个 Go/mod 输入保持不变。外部驱动通过公开 SDK `export/fuse.Mount` 启用官方 Debug logger，不修改 core、bridge、依赖或协议；日志 writer 在同一锁内分配序号、读取 CLOCK_MONOTONIC 并完整写入单行 JSON，写入错误会使诊断失败。配置为 local/native/raw、4 MiB chunk、workers4/read4/ahead4、32 MiB read cache、write queue32、SyncBackend，exclusive metadata cache、cached I/O、default_permissions、noatime、默认 PLUS，无 staging/history/writeback/backup；CPU 0–7、GOMAXPROCS=8，仅 helper 设置 `asyncpreemptoff=1`。affinity 不等于独占 CPU。

qualified CREATE helper 仅放行七个已有 action，并加入 API 单调时钟事件；原修改 syscall、每名字一次 Open/Close 或 unlink、不重试修改的语义保留。原源码、测试、差异及新增事件测试均保留。完整预检、路径准备和 worker ready 在时钟外；api-begin 在计时/worker 放行前，api-end 在完成计时和 self-RUSAGE 后，FORCE observer 不混入窗口。按服务端 **rx** 单调时刻划窗，再按本代 Unique 匹配 tx；logger 的 tx 时刻在设备写入前，不是内核接收确认。

两份新数据集各有 32 个稳定 base 文件，P1 新建/删除 256 个空文件，P16 为 512 个，共四个 API 窗口、1536 次成功修改、零错误。窗口都很短，Debug 写日志会改变调度，原始速率不能作为性能对照。

| 窗口 | 修改次数 | GETATTR：3600s / 0s | GETATTR NodeID / Attr.Ino | LOOKUP→ENOENT | parent 通知 |
| --- | ---: | ---: | ---: | ---: | ---: |
| CREATE P1 | 256 | 255 / 0 | 38 / 38 | 256 | 256 |
| UNLINK P1 | 256 | 255 / 0 | 4 / 38 | 0 | 256 |
| CREATE P16 | 512 | 833 / 9 | 38 / 38 | 512 | 512 |
| UNLINK P16 | 512 | 1003 / 13 | 4 / 38 | 0 | 512 |

父目录身份由每代成功的 `work→j000000` 名字边和属性重建，不假设协议 NodeID 等于持久 inode。新建代的父 NodeID=38、Attr.Ino=38；fresh UNLINK 代改为 NodeID=4，Attr.Ino 仍为 38。CREATE 窗口每个名字都有一次失败的 LOOKUP，均为 ENOENT；全部 API GETATTR 指向该窗口的父目录。表中通知是带目标的 `NOTIFY_INVAL_INODE` 请求数；并发完成日志没有目标/Unique，不能按相邻行强行配对，也不能把通知当作唯一内核触发原因。

首版解析器的七个合成测试实际通过，但未覆盖真实 CREATE 的简写回复：其 Entry 正则要求 tE/tA，误把 child Attr 更新到请求 parent，污染部分派生 kind/node-before 字段。原分析及测试未改写；终态图使用离线 V2 修正与独立原始边重建，GETATTR header/TTL 与父目标计数未受该错误影响。V2 首次纯 Python QA 又因代码块误置 rx 分支产生六个 ERROR，原失败保留；移到 tx 分支后九个测试通过，真实日志的 V2 离线 execute 仅一次、exit0，未重跑工作负载。官方 Debug 的 CREATE 回复省略 tE/tA，**CREATE 实际回复 TTL 不可观测，记为 null**；不能用源码默认值或 GETATTR TTL 代替。

helper 普通/race 各 15 个测试叶、driver 各 8 叶，均零 skip/fail；这只界定工具资格，不是新增产品全回归。实际采集一次完成，18 个 helper 命令、36 个命令日志及六份 wire 日志保留。每 case 经目录 fsync、完整 present/base/absence 校验及不 reseed 的跨代重开；六代均普通卸载、stock Server.Wait 和进程 wait=0，未显式观察 ServeDone。794 个绑定、两个生产文件与生产 mountinfo 守卫通过，终值自有 session/mount 清空；最终独立核对 259/259、提交前守卫 10/10 通过。

39 条解析未匹配的启动/卸载日志保留原文。RELEASE/FORGET 可跨 API 边界；P1 CREATE 窗内 RELEASE=255、P16 UNLINK 窗内 FORGET=511，不能据此判断丢请求。FORGET 本身无回复。长 TTL 仅表示用户态 Debug 输出，不能证明 kernel lease 采纳；本次也没有内核请求 reason、active/epoch 拒绝原因或 CPU 成本证据，不把零 TTL 逐条归因于全局 stamp。

[parent 晚 wire 正/负控](metadata-kernel-cache.md)已独立证明本机屏蔽通知、仅保留 epoch 时可以缓存旧 Nlink；本次不放松该约束。[目录 GETATTR 重读诊断](metadata-fuse-getattr-reread-diagnostic-20261113.md)的自然请求数资格此前也未通过，不能因本次归属结果重新宣称该方案有效。后续可回到 [CREATE 分配与 CPU 热点](metadata-current-create-profile-20261113.md)寻找独立候选，但本报告不承诺未执行的优化或测试，不作整体 XFS 达标、数学上限或完整 xfstests 结论。

外部证据根为 `/data1/compactfs-meta-wire-z8m8ef9u`；原始结果 SHA `2a17ff9a1c3264cf7442f9f548a2ba3a04aa0e32151ae074f6604363f6a4f671`。原始记录、首版解析失误、V2、QA 与独立审计分别绑定于[机器报告](metadata-parent-request-trace-20261113.json)，不复制整份 wire 或 794 项清单。更多范围见[性能索引](metadata-performance.md)。

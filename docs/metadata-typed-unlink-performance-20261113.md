# 原子删除门禁的 FUSE/XFS 对照

[删除类型门禁](metadata-typed-unlink.md)减少一次远端 Lookup，并修复类型检查与删除分离的竞态；
这次真实挂载测量没有证明本地全面提速。相对旧版，三轮配对吞吐中位数为单并发 **−3.47%**、
16 并发 **+6.47%**，仍未达到 XFS。[配对 JSON](metadata-typed-unlink-performance-20261113.json)
保存 18 个样本、同步时间、CPU/回调口径及原始证据路径和 SHA。

| 并发 | 旧版 native，ops/s | 新版 native，ops/s | XFS，ops/s | XFS / 新版 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 33,691 | 32,475 | 89,722 | 2.76× |
| 16 | 27,542 | 29,323 | 64,519 | 2.20× |

表中是每组三个样本的中位数，最后一列是组中位数之比；逐轮配对的 XFS / 新版中位数则为
2.764× / 2.212×。单并发三轮均回退，并发 16 三轮均提升，不省略反向结果，也不作统计显著性声明。
旧版为干净 `929cc610`，新版为干净 `8fdd3b8`；二者均纯 Go 构建，官方 go-fuse v2.12.1。

同一台 Xeon Gold 6336Y、Go 1.26.0、Linux 6.12.0-211.73.1.el10_2，使用 `/data1` 的同一块
XFS/NVMe，自有路径深度和字节数相同。每个文件系统保留十万个稳定基础文件，每例新建三十万个
空文件，在同一父目录删除，三轮交错比较旧版、新版与 XFS。CPU affinity 为 0–7、GOMAXPROCS=8，
不是 CPU 预留。native 使用正常 50 ms 同步策略、raw/4 MiB、本地 cached/write-through 和独占内核
元数据缓存，无 staging、history 或自动备份；空文件不触发 chunk 编码，不能推导数据吞吐。

路径准备、完整属性预热和 worker 就绪都在 API 时钟前。连续计时中每个名字只调用一次
`syscall.Unlink`，没有 `os.Remove` 的 rmdir 回退或修改重试。准备、删除返回、真实目录 fsync、
完整名称/基础集校验及 CPFS daemon 关闭重开分别记录。CPFS Fsyncdir 排空并持久化整个元数据队列；
XFS 仅同步和重新打开自有目录，没有卸载宿主文件系统。普通删除返回不表示逐操作持久化。

18 例共 **5,400,000 次成功、零 API 错误**，最短窗口 3.2745 s。原正式 run 在完成 17 例后，
最后一个 daemon 超过工具的 30 s 就绪期限，随后才发布挂载。原失败 JSON 不改；确认归属后普通
卸载，原父进程已退出，因此这一代的 wait exit status 不可得。只对尚未 prepare/计时的第 18 例
续测，保持同卷、同参数、同删集命名和既定顺序，将等待期限改为 180 s；没有重放已完成的 API。
续测还补上前一例及最后一例的重开校验。实际共 14 代，13 代观察到普通卸载及 exit0，晚挂载一代
仅确认普通卸载0及资源消失。后两次启动约 31.064 / 33.900 s，包含 Open/初始化，不能当成纯回放耗时。

更早两次小验证也保留：第一次在任何删除前因 writeback=false 下调用 CLI backend sync 而得到503，
工具随后改为真实目录 fsync；第二次在 32,768 次删除中出现19次 EINTR，没有重试或隐藏。
第三次小验证及正式所有 helper 子进程统一设置 `GODEBUG=asyncpreemptoff=1`，daemon 环境不变。
这排除一类可控客户端信号干扰，不证明先前 EINTR 的根因。

正式计时内单并发每例均有 299,999 次 GETATTR，LOOKUP 等其余已支持计数为0；16并发 GETATTR
接近删除数的两倍。计数没有 UNLINK 字段，也不包含被移除的内部 core.Lookup，不能用它证明 RPC 减少。
另用仅开启官方 Debug 的外部 `8fdd3b8` 副本诊断16次删除：16个 UNLINK 都指向协议父节点 `n7`，
相邻删除之间的15个 GETATTR 也全部为 `n7`。这次有日志开销的小诊断只确认请求身份，不用于性能比较。

结合上游 Linux v6.12 的 [fuse_unlink / fuse_dir_changed / fuse_permission](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/dir.c)
推断，这与以下链路相符：成功删除使父目录基本属性失效，后续 default_permissions 检查发现权限属性
无效，就请求 GETATTR。发行版内核的具体 CPU 成本仍待采样。当前目录 GetAttr 已是 RAM 查询，
不读取元数据数据库；再加属性副本不能消除内核往返。
尚未实现的通知复用方案也会被每次新 GETATTR 重新触发，暂不采用。保留权限、一致性和同步边界，
下一步分别采样旧/新 Go 与内核成本，再判断单并发回退及必要请求的优化空间。

正式数据独立复核 1,284 项通过；NodeID 诊断单独绑定，不混入该审查或三轮统计。
[功能验证](metadata-typed-unlink-validation-20261113.md)另绑定同一源码的全仓、race 和真实内核回归，
本报告没有重跑完整 xfstests。所有自有 PID/socket/mount 最终释放，生产 `/cpfs` 挂载、程序及配置
哈希未变。未部署 schema7 程序到现有 schema6 卷，也没有改内核、sysctl、设备或 cron。

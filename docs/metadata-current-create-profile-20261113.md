# 当前 native CREATE 的 CPU/cycles 诊断（2026-11-13）

在干净 `628a7458e5f3e54fbd488e6977d96ac96b756caf` 上完成 P1/P16 两例采集，
没有修改产品。运行时 ELF SHA 为
`a7ff4ddd973851c95f3d18ce13e281b234374b15ffcf739d66556084fa2ec26b`。
原始文件、工具资格、数值和 SHA 见[配对 JSON](metadata-current-create-profile-20261113.json)。

## 工作负载和确认边界

每例新建 native 卷，先准备十万空文件基集，再在另一个目录创建 565248 个空文件。
每名字一次 `O_EXCL` open 和一次 close，不重试修改；两例合计 1130496 次成功，零错误。
CPU0–7、GOMAXPROCS8、Go1.26 默认 GC、纯 Go；raw/4MiB、读写 worker 各4、
读缓存32MiB、write queue32、backend sync 模式，无 history/staging/writeback/备份。
本地独占内核元数据缓存、default_permissions、noatime、默认 PLUS、cached/write-through；
只有 helper 设置 `GODEBUG=asyncpreemptoff=1`。CPU affinity 不是独占 CPU 预留。

实际 CREATE 使用新增诊断 helper `075f07b2…`；原 `8f2394d9…` 负责 seed/sync，
原 `d09af668…` helper 负责完整 present 校验。新增 helper 保留原单次 API、计数、observer 和校验顺序。
工具普通/race 各24个有效叶通过，各有一个子进程入口跳过；Python 编排9项回归通过。
它们不等于产品全量测试或完整 xfstests，本步没有重复执行这些套件。

worker 停驻后，helper 启动只 attach 自有 daemon/helper 的 perf，再向 daemon 请求45秒
Go HTTP CPU profile。perf 先以控制 FD 的 enable ACK 放行，原始前后 observer 包围 API，
随后 disable/stop ACK 并 Wait。每个 ACK 为本机 perf ELF 实测的5字节 `ack\n\0`。
最早资格探针误以为 ACK 为4字节，失败记录原样保留；独立第二个小 CPU 探针与两例实际采集
均确认5字节，未重放 CREATE 来换取更好样本，也未修改 sysctl 或系统 perf。

Go HTTP 没有启动 ACK，100ms 延迟不是 ACK。profile 的 TimeNanos/Duration 是 builder
和收尾边界，不能证明精确启停时间或完整 API 覆盖。perf 含 API 邻近 observer，Go profile
另含异步处理、空闲和采样尾部；两者不是未加采样器的吞吐对照。

| 记录 | P1 | P16 |
| --- | ---: | ---: |
| CREATE API 秒，仅诊断 | 38.407713868 | 35.367865966 |
| LOOKUP 增量 | 565248 | 565248 |
| GETATTR 增量 | 565247 | 751925 |
| daemon Go CPU 样本秒 | 41.72 | 44.55 |
| gcBgMarkWorker 累计样本秒 | 8.06 | 7.05 |
| NativeEngine.prepareUpdates 累计秒 | 3.32 | 3.84 |
| Node.Create 累计秒 | 4.25 | 4.37 |
| RequestErrno 累计秒 | 1.11 | 0.83 |

perf P1/P16 分别5535/7125个 cycles 样本，LOST 均为0。按两个 attach 进程的 period 加权，
daemon user 为57.88%/52.23%，daemon kernel 为25.02%/25.86%，helper kernel 为16.09%/20.29%。
`fuse_dev_do_read` 累计 union 为9.26%/10.00%，`fuse_dev_do_write` 为4.80%/4.93%；
累计项重叠，write 同时可能包含回复和通知。FP 展开有未解析帧（59/85个样本含此类帧），
零 LOST 不保证栈完整，也不能把全部 syscall 样本算成可消除的 Go 开销。

## 下一步可验证的开销

CREATE、FUSE 收发、异步 native 准备和 GC 均有 CPU 样本。累计栈存在重叠，不能相加，
异步 worker/GC 的 CPU 不能直接解释为前台墙钟等待；没有 off-CPU 或锁阻塞时长采集。
GETATTR 没有逐次 NodeID 绑定，不能把所有请求直接归为父目录。

成功 Close 的 Flush/Release 返回 `syscall.Errno(0)`，传入 `RequestErrno(error)` 后接口并非 nil，
仍进行多次 `errors.Is` 和最终 `errors.As`。两份 profile 中大部分 RequestErrno 累计样本
来自这两个回调。这给出下步单独验证成功快路径的依据，但本步没有实现，也没有将其累计 CPU
换算为吞吐收益。Create 后 OpenData 的必要属性查询、句柄注册锁、缓存 fence 和取消规则均保留。

## 完整性、资源与结论

collector 全部 join 后才执行目录 fsync 和全量 normal/FORCE statx、Info 字段校验；
随后普通卸载，以全新 daemon 打开同卷、不 reseed，再核对基集和全部 job 摘要。
4代均普通 umount、进程 wait=0、socket/mount/PID 消失；这是 stock Wait 的进程观察，
没有另行测量 ServeDone。14条命令、28份命令日志、801项输入和2个生产文件哈希通过核对，
生产 `/cpfs` 的挂载签名未变；没有异常强卸或部署。独立审核85/85通过，
首版离线审核曾把 mount 对象列表与 raw 字符串误比，原报告保留，更正只涉及解析。perf 离线 parser 首次拒绝了原始空调用链，
随后保留空链重做解析，原失败和 parser 源码均封存，没有重采。

证据根为 `/data1/cpfs-create-profile-TCuoDSqh`。原始 `run/results.json` SHA 为
`91df75a36ed260698be0ca787f651981e65981663bdfe112847a963ed16e6921`。
本步没有同轮 XFS 或旧新版吞吐对照，不改变[上轮真实对照](metadata-sparse-links-v2-validation-20261113.md)
中尚未达到 XFS 的结论，也不代表完整 xfstests 已通过。整体优化目标继续进行。

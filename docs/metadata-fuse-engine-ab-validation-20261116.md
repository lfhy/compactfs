# FUSE 元数据引擎对照

本轮确认生产 FUSE 热目录路径不会因为更换持久化元数据引擎而显著改变。测试使用同一 `/data1` 隔离目录、同一 100,000 个空文件目录和同一构建产物 `/data1/cpfs-final-20261116.bin`，分别建立 bbolt、native、Pebble 三个独立卷。挂载参数固定为 `raw`、`worker-mode=local`、`metadata-backup=false`、`kernel-metadata-cache=false`，默认异步同步策略保持 50 ms；每个引擎先独立填充数据，再进行 3 轮 fresh 挂载，每轮 `readdir` 和 `readdir-stat` 各重复两次。helper 的每次操作均检查条目数、错误数和队列清理。

原始逐轮结果保留在 `/data1/cpfs-engine-fuse-ab-20261116/report.json`，脚本和运行时构建产物分别为 `/data1/run_engine_fuse_ab.py`、`/data1/cpfs-final-20261116.bin`。中位吞吐如下（单位：项/s）：

| 引擎 | `readdir` | 相对 bbolt | `readdir-stat` | 相对 bbolt |
| --- | ---: | ---: | ---: | ---: |
| bbolt | 400,480 | 基线 | 395,501 | 基线 |
| native | 403,341 | +0.71% | 394,379 | −0.28% |
| Pebble | 398,633 | −0.46% | 395,115 | −0.10% |

三引擎每格都没有错误，差异在本轮 3 轮样本中没有形成可采用的稳定优势。`readdir-stat` 期间的主要成本仍是 FUSE/VFS 属性路径和请求调度；引擎查询在 daemon 热路径中不是当前端到端瓶颈。因此本轮不改变默认 bbolt、native 或 Pebble 选择，也不把 native/Pebble 的微小方向外推为 XFS parity。后续优化应继续针对 FUSE bridge、内核往返和调度成本，并保持相同的可见性、同步和持久化边界。

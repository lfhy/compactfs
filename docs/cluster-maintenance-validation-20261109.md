# 两物理机副本修复、迁移与 FUSE 对照

收尾构建另完成一次四节点池跨机功能复验，结果与独立版本记录见[收尾验证](distributed-release-validation-20261109.md)；下文性能对照和原始样本保持不变。

2026-11-09 使用实际产品进程完成 RF4 节点池中的 RF3 修复和迁移，入口为独立 Gateway、Auth、单 Meta，三个本机 Data 和一个远端 Data。客户端使用真实 FUSE、direct 数据路由；远端经 SSH 管理，数据通过产品明文 HTTP 传输。完整结果见[配对 JSON](cluster-maintenance-validation-20261109.json)，复现工具为 [verify-crosshost-maintenance.py](../scripts/verify-crosshost-maintenance.py)。

本机地址 `192.168.68.254`，远端 `192.168.41.100`。本机使用新 `/data1/compactfs-maintenance-*` 目录，远端使用新 `/root/compactfs-maintenance-*` 持久目录；没有使用远端 tmpfs，也没有修改既有挂载、卷、设备或全局缓存。远端使用拷贝的本机纯 Go 二进制，两侧摘要相同：

```text
dabe1166b7794968275d0c78089712b73e20a72c4bb0405d312743df2e5a608b64bc866f12c0d466f5b00e8622c9abeb15a05dd8c585ab84fe9ef29994f3b758
```

这是本轮冻结二进制的 BLAKE2b 摘要。它包含维护接线；报告不表示后续其他功能变更的二进制已经重测。

## 故障与迁移

四个 Data 先全部注册并完成门禁安装。本机权重均为 1，远端权重为 1000，逐项核对初始 placement 都有远端副本。Meta 使用三秒节点租约，后台维护显式关闭，由管理员 RPC 驱动有界扫描，避免后台工作混入结果。

每个阶段都正常卸载本次 FUSE、停止本次 Meta，用公开的只读 snapshot walker 检查实际 placement，再从原目录重启。没有尝试并发打开活动 bbolt 库。

1. 所有写入经过 RF3/backend 确认和 `fsync` 后，另一个独立 FUSE 客户端读回全部数据并校验 BLAKE2b。
2. 对远端本次 PID 执行 SIGKILL；验证命令行和自有目录后才发信号。等待其租约过期，再执行 `server maintain --operation repair`，每条 placement 恢复到剩下三个本机节点。
3. 用原目录和原持久 incarnation 重启远端，执行 rebalance，所有 placement 重新包含高权重远端。
4. 将同一远端以 draining 启动，仍保留其读取资格；rebalance 将全部 placement 迁回三个本机节点。远端旧实体继续存在。
5. 再次重启 Meta，用全新 FUSE 挂载核对所有文件的完整内容。

三轮物理机运行分别完成 84、168、336 条 placement 的修复，以及同样数量的返回迁移和 draining 迁出；所有 placement 始终为三个不同 NodeID。8 MiB/writer 的页对齐轮次有 168 条记录，repair、返回迁移和 draining 迁出分别用时 0.752、2.149、1.145 秒。这是该小数据集的管理员 RPC 总墙钟时间，包含分页和验证，不代表持续迁移带宽。

单测另外覆盖伪造 receipt、CAS 竞争、取消、节点 incarnation 变化、旧门禁、活动上传保护、备份根保留和 GC generation 变化。这里的物理机脚本没有把这些单测称作物理掉盘或 GC 实测。

## 对齐对照与性能边界

raw、1 MiB chunk、应用每次 write 为 1 MiB。每个并发写入者拥有独立、预先生成的固定种子不可压缩数据。每次 Write 等待 RF3 对象/descriptor 和本机 Meta namespace/placement 持久化；随后单独计时 backend fsync。没有 Meta standby，不能将数字解释成同步主备吞吐。

应用读缓存、read-ahead 和 staging 关闭，读取验证使用另一个挂载或重启后的新挂载。宿主 OS page cache 保留，未清理全局缓存，因此读回不属于冷盘性能。测试未隔离宿主其他负载。

两轮相同 8 MiB/writer 数据集，共写 168 MiB；每轮每个并发等级只测一次：

| 并发写入者 | 普通 Python bytes，MiB/s | 页对齐 mmap，MiB/s | 普通 / 对齐远端实体字节放大 |
| --- | ---: | ---: | ---: |
| 1 | 44.92 | 98.11 | 1.9969 / 1.0000 |
| 4 | 120.30 | 202.22 | 1.9969 / 1.0000 |
| 16 | 257.52 | 547.47 | 1.9969 / 1.0000 |

上述墙钟区间约为 0.08–0.50 秒，是有完整校验的短样本，用于发现放大原因；不能据此声称磁盘、CPU、网络硬件极限或稳定生产吞吐。原始 JSON 保留每个写入者的 Write/fsync 时间。更早的 2 MiB/writer 轮次总共只有 42 MiB，单独保留为功能和初筛证据，不参与这张同数据量对照表。进程 CPU/I/O 计数采样还包括 SSH 采集间隙和心跳，只作为辅助证据，不能除以上述短墙钟区间来推断 CPU 利用率。

对照定位了明确的放大：普通 bytes 轮次产生 168 个完整 1 MiB 表示，以及 168 个接近 1 MiB 的中间表示；页对齐 mmap 轮次只有 168 个完整表示。远端实际对象文件的字节差分别为应用字节的约 1.997 倍和 1 倍；所有内容均校验相同。

原因与 FUSE direct I/O 的页数上限一致：`export/fuse/node.go` 对远程文件启用 direct I/O；当前 1 MiB MaxWrite 在 go-fuse v2.12.1 中协商 256 页。未页对齐的 1 MiB 用户缓冲会占用 257 页，内核将写入拆开；每个拆分的 Write 都有自己的 backend 确认，产生中间不可变表示。页对齐缓冲避免了这次拆分。该对照同时避免了 Python bytes 切片复制，不能把吞吐差额全部归给某一个函数。

本轮优化的是基准的缓冲布局，并证实实际放大来源；没有修改产品的确认边界，也没有将其称作 RPC 实现提速。仅提高 MaxWrite 不能在本机解决问题：go-fuse 会按内核页数上限 clamp，而本机缺少可供读取的 `/proc/sys/fs/fuse/max_pages_limit`，库回退到 256 页。产品若要进一步减少任意小写或未对齐写的放大，需要保持每次确认语义的表示设计和独立回归。

连接复用有实际证据：两轮 8 MiB 测试各有两条远端 Data TCP socket inode 跨三个并发等级保持不变；页对齐轮次在各轮后观察到 3、5、17 条已建立连接。采集同时检查 tcp/tcp6，并按本次远端 PID 持有的 FD 过滤。这证明部分 HTTP 连接跨轮复用，不表示每个请求都没有创建新连接。早期 42 MiB 轮次只读 tcp 而遗漏双栈 tcp6，空快照不作为未复用证据。

## 复现

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
# 先将二进制复制到本次 /data1 自有目录，运行期间保持该文件不变。
python3 scripts/verify-crosshost-maintenance.py --binary /data1/OWNED/compactfs \
  --remote-host root@192.168.41.100 --local-address 192.168.68.254 \
  --mib 8 --concurrency 1,4,16
python3 scripts/verify-crosshost-maintenance.py --binary /data1/OWNED/compactfs \
  --remote-host root@192.168.41.100 --local-address 192.168.68.254 \
  --mib 8 --concurrency 1,4,16 --aligned
```

`--local-only --local-address 127.0.0.1 --mib 1 --concurrency 1,4` 可先做本机功能 smoke，报告将明确标记为一个物理主机。脚本只停止它持有的进程和挂载，保留自有目录内的日志、数据与原始 JSON；不会自动清除其他测试资源。

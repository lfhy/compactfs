# 两个 clone FD 接入 runtime netpoll：RAM FUSE screen 未通过

正式 18 个 API 窗全部成功，28.8M 次单次 chmod、0 错误，9 代普通卸载并等待 ServeDone/进程退出；预设性能门失败，**REJECT，不迁移产品**。完整 18 样本、12 配对及 SHA 引用见 [JSON](metadata-fuse-clone-netpoll-validation-20261114.json)。整体 XFS 目标未达。

| 变体 | SDK、FD 与读取 |
| --- | --- |
| S | 官方 go-fuse v2.12.1，一个 blocking FD，RawConn.Control + syscall.Read |
| B | 外部 clone fork，canonical + 一个 IOC_CLONE FD，两个 blocking FD，Control + syscall.Read |
| C | 与 B 同一 ELF，只切启动 env；两个 O_NONBLOCK FD，各自 RawConn.Read/runtime netpoll |

共同 RAM daemon 和 fixed-pass helper 原字节复用旧资格源码：每 inode 独立锁保护 mode/ctime，Getattr/目录项 TTL 1 小时，Setattr 回复 TTL0，default_permissions/noatime。每路径每 pass 一次原始 chmod syscall、不重试；全量验证先普通 Lstat 再 FORCE_SYNC，核名称、ino/type/mode/size/nlink/UID/GID/atime/mtime/ctime。没有 core、engine、WAL 或数据后端。

机器为 Xeon Gold 6336Y、Go1.26.0、Linux6.12.0-211.73.1；CPU0–7/GMAX8，默认 GC/GOGC/GOMEMLIMIT，daemon 不设 GODEBUG，仅 helper asyncpreemptoff=1。无 chunk/codec/FPGA、profiles、drop_caches。各 API 前完整 reset0644→snapshot，计时后全量验证→独立摘要核验；属于预热 RAM 路径。

采前固定三轮 S/B/C、B/C/S、C/S/B，每轮 P 次序 1/16、16/1、1/16；每变体每轮一代，两个独立 API 各 100k 文件 ×16 完整 pass，即 1.6M 次。18 窗最短 3.491950438 秒，超过固定 2 秒门槛；没有据观察更改 N 或补采。

门槛为 C/B：P16 每轮速率比 ≥1.10、P1 每轮 ≥0.97，混合 CPU/op 每对 ≤1.10；另 C/S 每个 P、每轮速率比 ≥0.97，并须全部正确性/FD/生命周期守卫通过。下表按轮列全 12 对；中位数不能替代逐对门。

| 配对/P | 三轮速率比 | 三轮混合 CPU/op 比 | 配对中位速率变化 | 三轮门 |
| --- | --- | --- | --- | --- |
| C/B P1 | 0.766942354 / 0.858099089 / 0.766458585 | 2.286163236 / 1.623043769 / 2.290886042 | -23.305765% | FAIL / FAIL / FAIL |
| C/B P16 | 0.912471222 / 0.870221096 / 1.028588259 | 0.778517219 / 0.769544566 / 0.760413549 | -8.752878% | FAIL / FAIL / FAIL |
| C/S P1 | 0.762162070 / 0.858363933 / 0.756810075 | 2.317312962 / 1.627815927 / 2.337011255 | -23.783793% | FAIL / FAIL / FAIL |
| C/S P16 | 0.908804371 / 0.868318812 / 1.051662360 | 0.758481965 / 0.763949687 / 0.740932694 | -9.119563% | FAIL / FAIL / PASS |

C/B 的 P1 配对中位速率 −23.305765%，混合 CPU/op +128.616324%；P16 速率 −8.752878%、混合 CPU/op −23.045543%。P16 第三轮 C/B 为 1.028588259、C/S 为 1.051662360，保留这两个正值；前者仍未达到 1.10，不能以 CPU 下降或单轮正值覆盖整体门失败。混合 CPU 是 helper self RUSAGE 加 daemon 邻接 `/proc/<daemon-pid>/stat` tick 差，观察窗口和分辨率不同，不是精确 API CPU 或 off-CPU 墙钟。

S/B 的 Control 不持 per-File readLock；C 才使用会取得每个独立 File 读锁的 RawConn.Read。这里同时改变非阻塞、poll 等待及读取封装，不能声称“消除原 blocking Go 读锁瓶颈”，也不能把结果归因为已测实的锁或唤醒成本。普通回复仍走接收 FD，通知走 canonical，连接预算及旧取消处理保留。

实际 /proc 快照在每代 ready 及每 API 后核 FD 数/flags/每个 eventpoll tfd：S 为 1 个 blocking，B 为 2 个 blocking，C 为 2 个 NB 且分别注册 epoll。未逐 FD 跟踪真实内核请求数，不能声称两 FD 的流量分担；socketpair 原语测试不能替代真实 FUSE per-FD traffic trace。18 窗计时邻接协议增量恰为每窗 1.6M SETATTR，LOOKUP/GETATTR 均 0。完整成员/字段及摘要连续性依赖已绑定 helper 的真实校验，review 未再遍历数据集。

SDK normal/race 两模式各 34 PASS、1 SKIP，helper 各 26 PASS、0 SKIP；SDK 为含父组的测试事件，不是独立叶数，单独 child 入口 SKIP 属预期。真实 mounted cancel 在请求已注册、callback 已进入后只杀自有客户端，卸载前看到 ctx 取消，核一次 callback/mode 未改，再普通 Unmount、ServeDone/OnUnmount；socketpair 覆盖 EAGAIN、独立 FD/原路回复和关闭唤醒。真实内核 early-before-registration 或确切跨 FD INTERRUPT 路由仍未证明，也没有 payload/splice/retrieve 或全产品范围资格。

历史原样保留：QA 收据脚本在首个 Go 前修正事件标记/超时日志/TMP 清理；QA01、QA02 都通过，QA02 仅修测试异常成功分支的双重 close，三个 ELF 完全相同。首次小资格只记录 stats 非200断言失败，未留实际 HTTP 状态码/响应体，0 helper/0 API、exit1，清理守卫通过；默认 socket 路径 Host 的源码及改 localhost 后通过支持 Host 解释，但这是推断，不是实测400证据。修 Host 为 localhost 后在新 qualification-02-run 一次通过：六窗 3072 次，复核 351 项/0 mismatch。旧 runner/review/测试/freezes 与 correction 收据保留；当前 Python 绑定已变化，不能称早期 QA 对当前文件从未改变。正式使用 rev3 631 输入。

正式 session59331 与 review4459 均实际 wait0；复核 1037 项、0 mismatch，81 个 utility（72 helper +9 普通 umount）日志对、9 个 daemon 日志对保留。所有自有 PID/SID/mount/socket 已空，631 source、6 ready 绑定、二进制及生产文件守卫通过，`/cpfs` 与 `/mnt/model` raw mountinfo 不变。API 完整成功和性能门失败是两项结论；原 18 样本/全部配对不筛选、不重采。

这是 RAM transport screen，无存储持久化、fsync 或同盘 XFS 对照，不证明新卷重开/断电恢复、长 TTL 内核采纳、统计显著性或上限。产品依赖、runtime、缓存和部署未改，拒绝本候选，整体目标继续未达。

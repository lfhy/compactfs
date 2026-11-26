# 有界精确 Lease 清理与积压合并

本步为 direct durable lease 增加有界清理队列。常规小写 A/B 没有形成合批，
没有可辨识的吞吐收益；真实会话关闭突发中，32 个精确目标从32条共识命令合为1条。
它修复资源上限并减少已有积压的提交次数，整体写入性能问题仍未闭合。

## 实现与兼容

`writerlease.Manager.ReleaseBatch(ctx, []Record)` 最多64条。在一次 Authority
prepare 内匹配当前 ID、Epoch、Fence、完整 owner/range 和绝对 Expires，匹配后才去重。
旧、缺失或被改动的 token 被忽略，不会删除 renew 后的新 lease；空批和全部 stale
不写日志、不推进 epoch。一个匹配目标使用已有 v1 release，多个目标使用已有
v2 revoke targets，确定 Apply 验证所有目标后删除，未提交不先改 RAM。
返回 nil 只表示匹配目标提交成功或没有匹配，不证明所有输入都已撤销，不能替代
管理员 exact revoke。日志、快照、卷及凭据格式不变。

`files.NewServer` 对支持该可选接口的 WriterLeases 启动一个清理 worker。
Acquire 前非阻塞预占一个 MaxPlans permit（默认64）；活动 durable plan、排队
记录和正在提交的批次共享该总额。预算满时在 Acquire 前返回 EAGAIN。
Acquire 失败归还，成功后所有权转给 plan；drop 或构造失败仅移交一次清理任务。
队列容量等于 MaxPlans，入队持有 permit，因此不需要溢出 goroutine 或丢任务。
worker 收到首项立即提交，只非阻塞收取当前积压，最多64条，没有固定 linger。

每条任务从入队开始有5秒最佳努力预算，整批使用最早期限，已经过期的任务不
续开预算。成功、错误、取消和任务过期均结束本次尝试并归还 permit；失败不
构成 durable lease 已释放的证明。底层 Lease/Fence 仍由共识状态决定。
worker 拥有并复用有界数组，callback 返回后不能保留或异步读取传入 slice。
Close 在 RPC/reaper 排空和最终 drop 后持状态锁封队，锁外按 context 等待各任务
及独立 worker；worker 不因 Server context 提前取消而丢掉 Close 新增的任务。
超时重试沿用既有 releaseDone。底层 ReleasePrepared/文件关闭仍可能不响应 context。

不支持 batch 的嵌入实现保留原 scalar 清理。没有新 CLI/TOML 参数；FUSE、Afero、
NBD 继续共用 files direct 生命周期。RF3、quorum、Sync 和成功写入确认边界保持。

## 回归及完整门禁

writerlease 使用真实 weighted Authority 验证 renew、伪造 token、stale-first 重复、
64条上限、过期精确清理、取消/closed 不提前改变 RAM、重开重放。files 使用真实
HTTP/WebSocket RPC 与可控 WriterLeases 替身验证 Acquire 前反压、预算归还、
64+1拆批、最早期限、错误/取消、最终 Close 入队和并发重试；替身测试不代表共识故障。

全部命令 exit 0；常规 CGO_ENABLED=0，race CGO_ENABLED=1，均 GOWORK=off：

| 检查 | 结果 |
| --- | --- |
| writerlease 整包 count=1 | 4.478s |
| writerlease 整包 race count=1 | 6.378s |
| files cleanup focused | 0.215s |
| files 整包 count=1 | 11.894s |
| files 整包 race count=1 | 29.686s |
| go test ./... / go vet ./... | 通过 |
| go build -trimpath -o bin/compactfs . | 通过 |

Go 临时数据使用短 `TMPDIR=/srv/compactfs-xfs/disk4/t.PwcyZy`，避免 Unix socket
路径长度限制。日志和以下诊断均保留在独占目录：
`/srv/compactfs-xfs/disk4/cpfs-release-batch-ab-20261126.0A52Wp/`。
未写入或清理 /data1，未停止其他工作负载。

## 常规写入诊断：没有实际合批

base 为 `git archive dbb92fb` 独立构建；candidate 为该父提交加本步完整生产补丁。
两者均纯 Go trimpath。实际入口为隔离目录的 `run.py`，导入仓库 benchmark runner，
声明并实跑每轮400文件×c1/c8、256B raw、新鲜数据、每操作
CreateData+WriteAt+Sync(true)+Close，关闭 writeback/read cache/read ahead。
每轮独立3个 weighted Raft Meta、3个 RF3 Local Data、1个外部 Auth 和1个 Gateway
进程，同宿主 loopback；Auth 只有一个 voter，不是3节点 Auth 资格。
其他宿主负载保留。顺序为 base1→candidate1→base2→candidate2。

| 运行 | c1 wall s | c1 ops/s | c1 P50/P95/P99 us | c8 wall s | c8 ops/s | c8 P50/P95/P99 us |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| base1 | 5.620952 | 71.738 | 13699/15428/16372 | 4.648731 | 86.159 | 84703/111764/123397 |
| candidate1 | 5.470772 | 73.707 | 13167/15428/16051 | 4.535155 | 88.353 | 81414/107424/120977 |
| base2 | 5.620862 | 71.792 | 13699/15428/16699 | 4.583360 | 87.548 | 81414/107424/120977 |
| candidate2 | 5.570735 | 72.206 | 13431/15428/17033 | 4.570109 | 87.899 | 81414/107424/118605 |

四轮均800成功、0失败；两个 stage 各自校验三 Data 新对象 path-set 和 SHA-256
相关性，客户端抽样完整读回（c1为10、c8为16）。这是内容相关性，不是逐成功写入
API receipt transcript。所有 owned 进程退出，still_running_owned 为空。

停止自有进程后以 bbolt ReadOnly 打开各 Meta Authority 日志，四轮×三 Meta
**全部是800条释放命令、800个唯一目标、批大小全为1、abort=0**。
因此 median wall 约1.78%/1.37%的观察差异没有实际命令减少或统计区间支持，
不宣称性能收益，也不能替代正式旧/新3轮矩阵。

## 真实会话关闭突发：验证积压路径

额外 `run-burst.py` 启动同样真实3 Meta/3 Data 集群，通过公共 authenticated RPC
创建32个空文件和32个活动 direct plan；fresh admin lease.list 先确认32个 durable
lease。session.close 后轮询 fresh lease.list 到0，fence 始终为1，远早于30秒默认
lease期限。没有 Data payload，这只是功能演练，不是 RF3 数据写入或吞吐基准。

| 运行 | 三 Meta 各自 release 命令 | 目标/唯一目标 | batch sizes | abort |
| --- | ---: | --- | --- | ---: |
| base | 32 | 32/32 | 1×32 | 0 |
| candidate | 1 | 32/32 | 32×1 | 0 |

两轮 helper 与 harness 均成功，owned cleanup 为空；单次 drain 观察为41ms/4ms，
不作正式性能结论。候选实际复用 v2 revoke Reason=release，未通过 FenceAll 或
TTL 冒充释放。原始结果 close-burst-result.json、三副本只读计数均保留。
functional wrapper 的阶段计数不是普通 benchmark 文件计数，实际32文件由 helper
结果声明，不用 runner 的零 timed-stage 计数冒充完成基准矩阵。

## 证据绑定与剩余工作

`diagnostic-manifest.json` SHA-256 为
`d1a3abe54694e55b78f850f00d76058b1662777cf0eecc80dafb67577772f912`。
它绑定 base commit、两个二进制、实际两个 wrapper、helper源码/二进制、只读计数器、
六轮 report/summary、测试日志及完整 candidate-production.patch；补丁包含两个新增
生产 Go 文件，不能只用忽略 untracked 文件的 git diff。report 内 runner argv 为
被导入 runner 的记录，实际入口以 wrapper 为准。主 checkout 有本步修改，允许 dirty
仅为诊断；候选依据补丁和二进制 SHA 绑定，不宣称 clean HEAD 正式资格。

常规写入仍有 create、acquire、placement、mapping 和异步 release 五个 application
command。下一步处理 direct.prepare 持 Server.mu 等待 Store/签票的串行边界，再
评估持久事务合并；不能减少 RF3、关闭 Sync 或提前 ACK。跨物理机、物理掉电、
正式当前 HEAD 旧/新比较及完整生产 rollout 仍未闭合。

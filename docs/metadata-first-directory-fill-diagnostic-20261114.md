# 首次大目录填充诊断

本轮在现有机器上测新挂载首次遍历10万个文件，未采用运行时改动。六个未加观测样本中，Names/Info 各三例，中位分别为 **0.524648305秒**、**0.636299712秒**。两者每次均产生4169个 READDIRPLUS，独立 GETATTR 增量为0。缓存已经避免逐文件 GETATTR；首次填充仍需逐项构建、注册 FUSE inode 和生成属性回复。CPU 样本支持继续检查这部分的分配与 GC，尚不能给出删除某项工作后的收益。完整数据及原件 SHA 见[JSON](metadata-first-directory-fill-diagnostic-20261114.json)。

## 条件与计时

主树基线为 `e942e331`。未加观测及 CPU 组复用已验证产品 ELF `f217eae3…`；其构建版本 `92a59dc` 到基线的 Go/模块差异只有测试文件，逐文件绑定见原件。当前 helper 单独构建为 `9dc51dc7…`，并以实际 `-h` 核对参数。回复观测使用单独 worktree、源码冻结及 ELF，不替换基线或生产产品。

同 `/data1` XFS 隔离目录，Xeon Gold6336Y、Linux6.12、Go1.26.0、amd64；daemon/helper 均 taskset0–7、GOMAXPROCS8。产品 CGO0/GOWORKoff，daemon 使用默认 GC/运行时，只有 helper 设置 `GODEBUG=asyncpreemptoff=1`。native 元数据、默认50ms SyncInterval、backend 同步模式、raw/4MiB chunk，无 staging/history/元数据备份；默认 PLUS、kernel metadata cache 开启、direct IO 关闭。文件为空，不测数据或压缩吞吐。

每例普通复制相同已关闭卷，源锁、文件 SHA 和独立文件 inode 校验后启动全新 daemon。目标为根下 `d000000`，含100000个0644普通文件。native 在 OpenNamespace 时预加载 RAM，底层存储缓存暖；本轮测的是**首次 FUSE VFS 填充**，不是全层冷缓存。未访问目标目录进行 readiness 或预热；源码顺序与有限计数共同约束首次访问，不冒充完整 syscall trace。

每例只遍历一次，P1、用户批次256、不采逐项延迟。计时从打开目标目录前开始，包含名字位图的成员/重复校验、Info 成功检查及 close。计时后另做完整字段校验，正常卸载、daemon exit0，再对同卷新 daemon 完整重验并正常关闭；不重新播种。完整字段包括 inode、类型、mode、size、nlink、uid/gid 和三种纳秒时间，摘要均为 `f7221f8c…`；不跨文件系统比较 inode/时间或 st_dev，也不代替掉电验证。

## 六个未加观测样本

| ID | 操作 | 秒 | 首批 ns | 相邻 daemon TotalAlloc 增量 B | HeapAlloc 增量 B | GC 次数 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| v4-b00 | Names | 0.524648305 | 1773665 | 114299584 | 46838864 | 1 |
| v4-b01 | Info | 0.633958203 | 1597631 | 112164392 | 24572872 | 1 |
| v4-b02 | Info | 0.636299712 | 1671150 | 115351776 | -15992800 | 2 |
| v4-b03 | Names | 0.508211753 | 1455778 | 112134304 | 78101864 | 1 |
| v4-b04 | Names | 0.526177116 | 1594519 | 111107304 | 37497584 | 1 |
| v4-b05 | Info | 0.663187797 | 1634173 | 113221616 | 19733472 | 1 |

每例100000成功、0错误，LOOKUP/GETATTR/OPENDIR/READDIR/PLUS/GETXATTR 增量均为 **1/0/1/0/4169/0**。独立 LOOKUP 是目标目录路径解析；计数不包含 PLUS 内部的逐项 Lookup，也不能解释为属性工作为0。相邻 daemon 统计窗包含控制调用与 GC，不是精确 API 分配或 RSS；保留 b02 因 GC 出现的负 HeapAlloc 增量。六个短窗用于定位首次填充，不验收微小性能差异。

## 独立回复与 CPU 观测

回复组只有两例，Names/Info 分别0.532640920/0.640599670秒，不与基线池化或推断稳定观测开销。有界16384条标量记录器在首目录 handle ReleaseDir 后写出并封闭，不保留请求缓冲、EntryOut 或名字引用，后续字段校验忽略；溢出、scope 冲突和写出错误显式失败。两例均未溢出、单 handle、4169个唯一请求号、全部 PLUS/status0、无返回时取消。

| 每例回复数 | 项数/回复 | 准备的 payload B/回复 | 返回原因 |
| ---: | ---: | ---: | --- |
| 4165 | 24 | 4032 | buffer-full |
| 1 | 24（含2 dot） | 4016 | buffer-full |
| 1 | 18 | 3024 | iter-exhausted |
| 2 | 0 | 0 | iter-exhausted |

内核请求缓冲均为4096B；每例合计100000非 dot、2 dot、**16800320B payload**。只有 dot 的 node ID 为0。这里测 adapter 返回时准备的回复体，不含协议头或内核消费 ACK；条目总数本身不证明名字唯一，唯一性由 helper 位图核验。三次 iter-exhausted 中只有两次为空成功回复。

CPU 组另有两例，使用原基线产品，各覆盖一次完整首次遍历。通过项目 `/goroutines` 观察同一 Profile/sleep goroutine 在 helper 前后均活跃（Names GID47、Info GID16），helper 全进程处于两次观察之间；profile join 后才做字段验证。两份约10秒 profile 分别只有32/34个10ms加权采样单位，即320/340ms CPU；聚合记录数为31/32。整个窗口还包含 idle、后台和控制工作，不是精确 API CPU，累计栈不能相加成关键路径比例。

Names 样本出现 `lookupWithCache`/`Node.Lookup`、identity 注册及分配/扫描；Info 样本出现 `readDirectory`、bridge addNewChild/addNewNode、Node 构造和分配/扫描。只能据此提出下一候选，不能把采样份额当成预计提速。额外 `unsafe.Sizeof` 检查显示 amd64 Node 为368B，已包含128B Inode 和184B Entry；不是分配器尺寸或实测每项 heap/RSS，也没有单独 Entry allocation 可直接省去。

## 资格、失败记录及结论

当前 helper 普通/race 各15个 PASS 事件；原4096上限和新16384上限各自完成完整 FUSE 普通/race（每次187 PASS、26 SKIP 事件）、真实 native 默认 PLUS/显式 AUTO NoGaps（每次2叶、5 PASS 事件）及纯 Go 产品构建，命令均实际 exit0。父测试计入事件数，不当独立用例数；既有测试未启用观测，启用路径由两例真实回复组覆盖。未运行新的全仓、vet 或完整 xfstests。

最初旧 helper 只支持 `-repeat`，被错误的 `-repeats` 参数拒绝，helper 实际 exit2、目标尚未遍历；原外层退出码未观测，不推断为成功。保留原结果和清理守卫后，另建当前 helper、计划与 case ID。4096→16384 上限来自采样前静态布局检查，原源码/资格保留、新版重新资格，不是观察溢出后换样。首次 CPU 尝试因误用未注册端点404，在 helper 前退出，外层实际 exit1；保留的空闲 profile 不计首次填充证据。修正为项目真实端点后使用新 case ID，未覆盖失败或重放有效样本。

基线与回复原件独立复算分别通过398/8519项，CPU 独立复核160项、发布数值复算239项通过；发布复算的临时脚本首次把计划 variant 拼错，断言停止且未写输出，此工具错误另记于收据。checker 作者也审过 runner，独立指数据复核，不声称组织独立。六基线、两回复、两 CPU 共十次遍历、20个普通 daemon 代均完成字段/重开验证。最终守卫核3269输入绑定、88个记录 PID/SID 已退出、自有挂载/socket/TMP为空，现有三挂载及生产二文件不变。原件根为 `/data1/cpfs-firstdir-5oobszyf`，入口、失败、源码、ELF、命令、退出码及 SHA 均保留在 JSON。

下一步优先评估 Node 表示与 bridge 注册的分配，先解决公开 `Node.Entry`、别名/硬链接、Forget/重查、rename 与打开删除的生命周期边界；它目前仅是候选。逐回复统一 epoch 检查仍是未测备选，当前粗粒度样本不足以优先归因该锁。没有采用运行时、修改默认或持久化边界、更新 `/cpfs`，也没有新的匹配冷态直接 XFS 对照；既有暖读及写入 XFS 结果不与本轮池化，整体目标继续。

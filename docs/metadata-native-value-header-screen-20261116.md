# native 不可变 value header 筛选（2026-11-16）

候选未通过固定组件门槛，不采用，也不进入真实 FUSE 筛选。将 AVL 节点从 64B 缩为 48B 虽减少部分路径复制字节，却增加每次 Put 的对象数；16 回调 CREATE 准备慢约 4.69%–6.12%，Range 分页慢 7.45%。这不是 FUSE/XFS 吞吐结果，不能作为达到 XFS 的证据。全部三对原值、判门和内存报告见[机器记录](metadata-native-value-header-screen-20261116.json)。主线及生产 `/cpfs` 未变。

## 候选与成本

两棵隔离源码均来自 `101205e46417dc150539fac64ac9bbc25b4f4385` 的 git archive。候选保留 inline key，将 `nativeNode.value []byte` 改为指向不可变 `nativeValue{bytes []byte}` 的指针。每个逻辑 Put 分配一个 header；COW 路径复制、旋转和 successor 删除只共享 header。覆盖时替换指针，不修改已发布字节。

公共 Put 仍复制输入，Get 仍返回独立副本，Range 保留每次调用独立的借用缓冲及冻结根；失败重试、owner 代数、WAL 格式、Sync/Compact/replay 边界保持。生产差异仅涉及 `native_tree.go` 及 Compact 的 value 解引用；五个已有测试/benchmark 文件只作机械解引用适配。共同实验 helper 不属于待合入实现。

Go1.26/amd64 实际布局为 baseline 节点 64B、candidate 节点 48B 加 header 24B。设实际新建路径节点为 C、Put 为 P，结构分配的模型节省为 `16*C - 24*P` 字节；这不包含共同 key/value backing、frame 等分配。高复用的私有路径可减少节点复制，仍须承担每 Put 的 header。

单个 N 记录根的结构从 `64N` 增至 `72N`，对象数从 N 增至 2N，指针槽从 4N 增至 5N。它不是减少活跃内存、对象数或 GC 扫描的方案。本轮未采 CPU/GC profile，不能把耗时变化精确归因于 GC、cache miss 或某一指针读取。

## 固定组件对照

Xeon Gold6336Y、Linux6.12、Go1.26、CGO0/GOWORKoff；两侧均 CPU0–7、GOMAXPROCS8、GOGC100、GOMEMLIMIT off，无 profiler 或竞争基准。CPU 亲和不代表独占。三对固定 AB/BA/AB，每格 `-benchtime=1s -count=1 -cpu=8 -benchmem`，共 18 个 benchmark 命令、96 行、16 格，未追加轮次。

CREATE 使用既有 `BenchmarkNativePrepareCreateCallbacks`：捕获真实 applyCreate 回调，对同一 100k inode/dentry fixture 运行 prepare-only RAM 工作；旧根、完整结果根及不可变 frame 操作/顺序在计时外校验。不含 Namespace 发布、队列、timer、WAL 编码/I/O、fsync 或 FUSE。

下表均为三对 candidate/base 比值的中位变化，耗时正值表示变慢，分配正值表示增加；不是两组中位数之比。

| CREATE Put 数/回调 | 回调/group | 耗时变化 | B/group 变化 | allocs/group 变化 | 联合门 |
| ---: | ---: | ---: | ---: | ---: | --- |
| 3 | 1 | −2.009% | −18.739% | +3.846% | 通过 |
| 4 | 1 | −2.971% | −19.293% | +3.922% | 通过 |
| 3 | 2 | −1.574% | −19.137% | +4.110% | 失败 |
| 4 | 2 | −1.313% | −18.182% | +5.031% | 失败 |
| 3 | 4 | +2.400% | −15.607% | +6.667% | 失败 |
| 4 | 4 | +2.562% | −13.926% | +7.921% | 失败 |
| 3 | 16 | +6.124% | −5.753% | +12.834% | 失败 |
| 4 | 16 | +4.687% | −3.307% | +14.035% | 失败 |

采前门槛为每格 B/group 至少少 10%；count1 耗时最多增加 2%，count2/4/16 至少快 2%。仅 count1 两格通过；count16 还同时违反字节门。三对不足以建立统计置信区间，但足以按原门拒绝候选，不能放宽门槛或只挑 count1。

| 控制 | 耗时变化 | B/op 变化 | allocs/op 变化 | 门 |
| --- | ---: | ---: | ---: | --- |
| sync single Put1 | −5.492% | −18.644% | +4.167% | 通过 |
| random single Put16 | +1.071% | −18.105% | +5.861% | 通过 |
| empty callback16 | +1.039% | 0 | 0 | 通过 |
| Range freeze then Put4 | −0.617% | −15.291% | +3.738% | 通过 |
| 单回调同 key Put256 | +6.347% | +7.704% | +42.244% | 失败 |
| 随机 private Get | +4.979% | 0 | 0 | 通过 |
| 随机 public View.Get | +4.801% | 0 | 0 | 通过 |
| public View.Range page256 | +7.450% | 0 | 0 | 失败 |

所有控制的耗时上限为 +5%；读取额外要求 B/op、allocs/op 不增加。Put256 保留原 fixture/benchmark，允许最多 +6144B/+256 对象/group，实测约 +4784B/+256 对象，字节及对象门通过，耗时门失败。三个读取控制共用经公共 Put/真实 commitUpdates/RAM Write 建立的 100k nil/empty/64B fixture；一个 op 分别表示一次查询或最多 256 项的一页。计时内只累计长度 sink，完整有序 KV 字节校验在计时外，并非逐次计时读取的字节 oracle。全部原值保留，包括第二对 private/public Get 的 +26.46%/+14.72%，没有删除离群值。

## 连续覆盖与旧 View

另四个独立进程各从 100k key/64B value 开始，经相同公共 Put clone 和真实 commitUpdates/RAM Write 连续覆盖八轮；不逐轮重置根。无 View 顺序为 base/candidate，held View 为 candidate/base。旧根只由活跃公共 View callback 持有，完整核对 cycle0 值后释放；控制器不保留 root/Tx/ops 或预期值 map。

seed、cycle2/4/8、release 各执行两次 GC，然后先读取 HeapAlloc/HeapObjects，再单独遍历可达图。图结果只有数值，不保存 root 或遍历 map；这些诊断不属于吞吐测量。

| 模式/阶段 | candidate 比 base 多的结构字节 | 实测 HeapAlloc 差范围 | 实测 HeapObjects 差范围 |
| --- | ---: | ---: | ---: |
| 无旧 View，所有五点 | 800,000 | 800,096–800,720 | 99,998–100,003 |
| held View，覆盖 cycle2/4/8 | 1,600,000 | 1,599,616–1,599,840 | 200,001–200,003 |
| held View 释放后 | 800,000 | 799,840 | 100,003 |

所有图、backing 和预算门通过。无 View 始终 100k 节点；held 覆盖后旧/新并集为 200k 节点，header 与节点一一对应，没有随 cycle 增长。释放后回到单根。key/value backing 的两侧计数及字节相等。HeapAlloc 容许差采前固定为 `12*unionNodes+65536`，实际结构差为 `8*unionNodes`。这些是堆与可达结构，不是 RSS，也不能解释为内存收益。

## 资格与证据边界

最终 V2 两侧完整 meta 普通测试、race、vet、纯 Go 产品构建、test ELF 构建与布局观察共 12 命令通过；小 N257/两轮 helper 资格包含在普通/race 中。正式 22 命令全部退出0，96 行、四个内存报告完整，无解析或校验错误。没有真实挂载、XFS、完整根测试、xfstests 或生产更新。

外部根为 `/data1/compactfs-native-value-header-jatrdcga`。`freeze-v2.json` 绑定 3157 项源码、工具、ELF、计划和资格证据，SHA `ed382802454da348562fd7b97e359a43879665ef6759947f9f3c3414a81d7d29`。产品 base/candidate SHA 分别为 `e5bf5d49f460c13fe031164e62aa0b98349396d0001ec4e25e7ccbad23499401` / `1839e59cc4f4a515cf08baa2baac889f36e562fdf2a92aaedd162cc6d0247666`。原始 command receipt、96 行、四报告与离线分析均由 `final-receipt.json` 绑定；机器记录保留完整路径、SHA 和配对结果。

独立只读审计以另一解析器从 raw 重算精确分数配对门、十个内存点及文档数值，结果一致，3157 项冻结输入和 81 项最终证据哈希匹配。`independent-audit-v1/audit.json` SHA 为 `aba80eefb8bd1f691eef8520784a6b7bfcf2859c482b522809216ec124bf4f10`。首稿曾将实际 BA 次序与归档的 base-first 顺序直接比较而停止；按 `(pair,side,name)` 校正后通过，原失败输出保留，没有更改或重跑测量。审计引用在数值核对后补入，原结果不变。

V1 仅做资格、没有性能负载；V2 只修正节点大小注释并独立重测重建，正式结果全部来自 V2。V1 原 patch、ELF、各命令 stdout/stderr 保留，但两个原索引被 V2 资格脚本错误覆盖，改注释前也未另存完整源文件。此缺口单列，不把 archive+patch 重建称为原件，也不把 V2 索引冒充 V1。最终 V2 与正式输入完整冻结。

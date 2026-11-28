# Meta 写路径阶段诊断：固定两组首次结果

本步用私有 server 插桩把 Meta RPC 的阶段边界记录到进程内有界数组，再对原 SDK 的两个固定目录做一次诊断。主树没有加入插桩或新接口；主树仍为 `82e621e`、1419 个 Go/module 输入、`c27542c5b9479b85ed322b3c558ecd9dbe18a8f430a05bb13a6303062ae106c9`。私有 T 源码基于 `8ca74defe025fd87f03c225c3004ccfc8f3471d1`，1427 个输入的 NUL 路径清单 SHA 为 `14c9f8ba3bfc4e4140237c2a52585e3d5b52071c28daf57044859e9d5b8a19a9`；产品 ELF 为 `a10a78d3a2dc2e914c707be1e294178658aad3a42511c3ca2c60bf3f347b314f`。这些输入只在 `/srv/compactfs-xfs/disk4/cpfs-meta-phase-profile-20261129.Ja8FxB`，没有写 `/data1`。

## 固定矩阵和结果

两组按小目录→大目录顺序执行。小组为 0 个预存文件、64 个 warmup、1,000 个测量写入、1,000 个完整读回；大组先写入 9,000 个预存文件，再执行同样的 64/1,000/1,000，并完整读回 9,000 个预存文件。每次都是原始 `CreateData/WriteAt/Sync(true)/Close` SDK、4 KiB raw、1 MiB chunk、backend sync、单 writer、三等权 Meta、三 RF3 Data 和独立 Auth/Gateway，同宿主 loopback，`CGO_ENABLED=0/GOWORK=off/GOMAXPROCS=2/GOGC=200`。

| 组 | measured 写入观测 | measured 阶段耗时 | full readback | measured 阶段失败 |
| --- | ---: | ---: | ---: | ---: |
| small（0 预存） | 1,000，115.563584 ops/s | 8.653245 s | 1,000 | 0 |
| large（9,000 预存） | 1,000，107.738114 ops/s | 9.281766 s | 1,000 | 0 |

这两个数字是阶段诊断的观测值，目录人口不同且每组只执行一次，不能作为 A/B、正式吞吐资格或历史 20.5397 倍差距的重测。两组所有预热、测量写入、测量读回和大组预存读回均为 0 失败；RF3 是三 Data 路径和 raw SHA 的 spot-check 关联，完整读回使用 SDK checksum，均不构成逐 API ACK receipt 或掉电证明。

首次 driver 在小组产品正常退出并完成清理后，旧 verifier 因 warmup 的 `verified` 字段使用 `omitempty` 而省略字段，产生 `KeyError`，大组未启动。原终端和日志保留在 T。独立 v2 verifier 只把缺失字段解释为原格式的零值，仍严格要求测量写入 16 次抽查和两组完整读回各自的确切计数；小组复用既有结果，大组只启动一次。v2 terminal exit 0 表示诊断完成。

## 服务端阶段边界

每个 Meta 进程按六个 root 方法各自独立计数，每 32 次取第 1、33、65 次样本。记录包含 `rpc.handler`、`files.gate_wait`、state/file lock wait、snapshot、lease、grants、publish、namespace commit、Authority gate/prepare/proposal 和 caller-context replica sync。`files.gate_wait` 只覆盖该 RPC caller 的等待；共享 sealed cohort 的后台 quorum 工作从共享 gate context 派生，不挂到某个 caller。`authority.proposal_complete` 包含 quorum、持久提交和 leader 本地 Apply 等待，不能解释成单一 fsync。`replica.native_sync` 包含原调用者上下文中的 native lock/flush/Sync；Raft 后台 Apply 的 Sync 使用生命周期 context，没有被虚构成 caller 子阶段。

所有阶段先留在进程内内存，Meta 原始 `Run` body 的全部 defer、drain 和 close 完成后才以 O_EXCL 0600 写 JSON。输出有单调时钟和 Unix anchor；分析器要求 endpoint 差值不超过 1 ms，并把测量 SDK 窗口两端各 1 ms 内的 root 排除。父子区间做 union 和 direct-child subtraction；不同 root、不同进程的 wall interval 不相加。

测量窗口内实际有请求的只有 leader Meta；其余两个 Meta 输出 `valid=true`、无 overflow、method counter 为零，保留为完整进程证据。leader 的阶段诊断摘要如下，单位为纳秒，数值是同一进程内选中 root 的 inclusive union；嵌套区间可能重叠，不能把行相加。

| 组 | 方法 | root union | proposal complete | files gate | namespace commit | native sync |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| small | `create_data` | 34,991,478 | 27,267,275 | 5,186,247 | — | — |
| small | `direct.begin` | 37,475,320 | 24,619,580 | 5,645,313 | — | 77,322 |
| small | `direct.prepare` | 25,522,271 | — | 5,258,170 | — | — |
| small | `direct.publish_commit` | 75,429,537 | 64,774,490 | 5,633,948 | 38,169,148 | 41,124 |
| small | `file.sync` | 25,631,639 | — | 24,811,550 | — | — |
| small | `file.close` | 5,949,072 | — | 5,104,610 | — | — |
| large | `create_data` | 37,091,611 | 28,308,999 | 6,002,673 | — | — |
| large | `direct.begin` | 39,001,932 | 25,403,364 | 5,847,899 | — | 85,719 |
| large | `direct.prepare` | 25,007,349 | — | 5,775,619 | — | — |
| large | `direct.publish_commit` | 74,891,065 | 63,433,061 | 6,055,348 | 36,947,941 | 47,811 |
| large | `file.sync` | 25,453,744 | — | 24,596,768 | — | — |
| large | `file.close` | 6,772,174 | — | 5,900,840 | — | — |

`direct.publish_commit` 的 proposal 和 namespace commit 区间较大，`file.sync` 的 gate 区间也占其 sampled root union 的主要部分；这是阶段定位线索，不是 CPU、磁盘 syscall 或跨进程墙时的等价物。插桩本身会增加 context/atomic 开销，结果只用于下一步优化点选择。

## 验证、预算和证据边界

私有源的 gofmt、受影响包测试、全量测试、race、vet 和 `go build -trimpath` 均实际退出 0；完整 QA wall 229.723586272 s。定向新测试普通/race 各 19 个 leaf，既有回归普通/race 各 56 个 leaf，均无 skip/fail；11 个既有业务文件的 observer/callee 还原与基线逐字节一致。独立实现审计 125 checks/0 fail，三工具静态审计 22 refs、15 个内存 mock、0 must-fix。

两组结束后独立审计 7,314 checks/0 fail。主预算按记录/文件对象而非字节统计：Meta Authority+Raft physical copies 337,182；Auth 两个停止态 bbolt 文件用 bbolt v1.5.0 的 16-byte leaf element header 做保守 size-derived upper，共 16,384，固定 reserve 50,000；SDK actions 22,160；namespace/backend/Auth 文件路径 77,904；实际 span 19,244，预留 span slots 96,000；focused 新测试保守上界 9,044×6=54,264。primary conservative total 为 637,510，另把 actual span 再加一次的敏感性 total 为 656,754，均低于 830,000 声明上界和 1,000,000 绝对上限。Auth upper 不是实际 journal count、链校验或业务操作数；三 Meta offline reader 不覆盖独立 Auth。

主要证据均在 T：

- runtime admission v2：`runtime-admission-v2.json` SHA `4aa7b5662eca5d82790369a9143be128f0fa04c66b8a4f0a3b686dab854be101`，固定 129 输入、small/large 容量 8,000/24,000×3，总 96,000 slots。
- fixed result：`screen-results-v2.json` SHA `3230f9f1adf3ad74c64b91940f80b3199f5bd40f461ef885808272ada4ce3c47`；independent audit `audit-runtime-v2.json` SHA `4b744b6aa3860fa3bb537ac5670bc4f7a631a7c49d69c784aa472f109127627f`。
- terminal：v1 失败 SHA `5f19ef8e1385cb69dd9dd51262b642647a2908c0a6f2e6f49c05592c898839bc`；v2 完成 SHA `e6f8f5ae8ab8bc9c4cc6e2ca4102dfece108fe8d4a3dd4499f092c0ee034e0ea`。
- static/tool/implementation audit：`tool-static-review-v1.json` SHA `5e0da6e0e995d77a18d95d0d9c071b9a9c0f05ddfefd0b3be2df05ce089f53ac`，`implementation-independent-audit-v1.json` SHA `8f0555c6cbda3f43a1f3a99bda39ca6f7c2c256115169fe9524774a1b0078cac`。

这一步没有把私有插桩合入生产，也没有改变卷格式、wire、Lease/Fencing、quorum、Apply 或 Sync 确认边界。它把下一优化重点收敛到 `direct.publish_commit` 的共识/提交等待与 caller `files.gate_wait`，并保留这些阶段的正确性边界；跨物理机、掉电、正式性能资格和 HashiCorp 生产切换仍未闭合。

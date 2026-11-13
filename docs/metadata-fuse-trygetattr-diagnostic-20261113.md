# TryGetattr 自然触发诊断：停止候选（2026-11-13）

外部 TryGetattr 原型通过聚焦资格测试，但两个自然热窗均未触发 Try：P1 的1000次、P16的1600次 forced statx全部成功，均走普通 Getattr。停止候选，不进入正式性能筛选、不合入产品或修改 `go.mod`。这是路径触发诊断，不是吞吐、CPU或XFS对照；计数和冻结引用见[机器记录](metadata-fuse-trygetattr-diagnostic-20261113.json)。

原型基于官方 go-fuse v2.12.1，仅在原 `readRequest` 需要补充备用reader时尝试显式非阻塞属性契约。Try命中才省去该次补充，未命中保留原路径；普通Getattr不会被推定为非阻塞。共同RAM Node的原Getattr/Setattr函数正文保持逐字一致，新增目录专用TryLock回调。官方原源、附统计的stock及candidate分别保留，未构建stock吞吐对照。

| 热窗 | forced statx成功 | 普通Getattr增量 | Try attempts / hits / misses增量 | 备用reader创建增量 | reader预留计数（前→后） |
| --- | ---: | ---: | ---: | ---: | ---: |
| P1 | 1000 | 1000 | 0 / 0 / 0 | 0 | 5→5 |
| P16 | 1600 | 1600 | 0 / 0 / 0 | 0 | 2→2 |

固定GOMAXPROCS=8，提前打开目录FD，再逐次执行 `statx(AT_EMPTY_PATH|AT_STATX_FORCE_SYNC)`，无EINTR重放；2600次均返回合法inode/mode、0错误。每代在热窗前各有一次Try hit，不混入表中增量。已有reader使这两个窗口的补充条件不成立；预留计数不是全部goroutine数量。没有退reader、改请求预算、追参数或制造触发，也不能据此证明其他负载永不触发。

普通及race-v2各29叶通过，覆盖FH pin/Done、身份争用与busy fallback、hit/miss/error/panic、请求/缓冲计数、写失败后的reader恢复及socketpair INTERRUPT。它们早于末次只读Server统计method与godoc调整；核心Try/handoff/write-error逻辑相同，最终源码由两项真实内核探针编译执行，不能称最终全树race已通过。真实内核busy-INTR程序仅编译、未执行，不能用socketpair通过替代该覆盖。

两代均普通卸载、等待Serve返回，最终reader、请求字节及注册请求数为0，无应急清理；冻结源与生产守卫通过。未做产品完整回归、数据/splice资格或正式计时；Try也不承诺硬实时，传输记账、分配及回复syscall仍存在。本探针不与此前[inline reader](metadata-fuse-inline-reader-validation-20261113.md)、[netpoll](metadata-fuse-netpoll-validation-20261113.md)或[directRaw](metadata-fuse-direct-raw-validation-20261113.md)实验合并分母。

证据根 `/data1/compactfs-fuse-trygetattr-doe5dhd9`；资格摘要SHA `b4790258ccbc37b6023a6589f322d5098b7a0b6fd5f66d2402c9c5c13d6c4aed`，内核原始流SHA `da7550740dfa279618714b6dd7d132b6251250951c69e659e3ac1506d84b363c`。补丁、源清单、原始测试流与最终receipt的完整SHA保存在JSON。

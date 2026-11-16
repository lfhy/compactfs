# FUSE 固定通知帧资格检查（2026-11-16）

Linux `Server.InodeNotify` 固定 40 字节帧候选，在真实 socket 组件对照中从
176 B/5 alloc 降到 0 B/0 alloc。但首次挂载回归失败，**候选未合入**，
没有运行 FUSE/XFS 性能 smoke 或正式对照，不能据组件结果宣称端到端提速。
原始失败、全部组件样本与输入哈希保存在[配对 JSON](metadata-fuse-notify-frame-qualification-20261116.json)。

## 输入与候选范围

从干净 `7b7c9db263e1002744f2ffa5eb9695dace90b3d1` 归档生成两棵外部树；
候选只修改 Linux FD helper 并新增 Linux Server 方法，没有改变 core、元数据
引擎、通知 fence、TTL 或持久化边界。工具链为 Go 1.26.0、默认 Green Tea；
普通测试与构建 CGO=0，race CGO=1，均 GOWORK=off、CPU8–15、GOMAXPROCS8。
CPU affinity 不代表独占 CPU；控制与离线分析使用 CPU0。

正常 Linux FD 路径按现有 wire 格式编码值类型帧，并在完整 write/EAGAIN poll
期间持有 FD I/O 引用。Debug、无 FD、nil writer 保留 generic 入口；非 Linux
保留原实现。冷 poll 的包、错误和回调仍逃逸。真实 FD 路径会绕过私有非 nil
自定义 writev hook，不能把回退范围写成“所有自定义 writer 均不变”。
没有加入 EINTR 或短写重放；通知提交前门禁和卸载引用边界保留。

## 组件与回归结果

共同私有测试文件在两树中逐字相同：各 12 个正常叶子测试、race count=10
各 120 个叶子测试通过；Darwin/amd64 的 fuse/fs 编译通过，没有非 Linux
运行证据。覆盖独立结构序列化的完整 wire、负 offset/length、Debug、空入口、
真实重复 EAGAIN、RawConn cerr 优先级与阻塞/poll 关闭。注入 EINTR/EINVAL
属于 RawConn 返回错误，不能当作实际 syscall 中断或部分写入测试。

真实自有 AF_UNIX SOCK_SEQPACKET 基准包含通知发送、peer.Read 及完整字节校验。
六轮 AB/BA 共 12 个进程、24 行，每个进程在计时外验证实际 affinity/GOMAXPROCS。
预声明门只要求六对 Server 分配均严格下降、generic 控制分配不变，没有时间门。

| 入口 | 基线 B/op、alloc/op | 候选 B/op、alloc/op | ns/op 中位 B→C | 六对 C/B 时间比中位 |
| --- | ---: | ---: | ---: | ---: |
| 实际 Server | 176、5 | 0、0 | 1560→1182.5 | 0.761217 |
| generic 控制 | 176、5 | 176、5 | 1548.5→1551.5 | 1.002905 |

组件分配门通过，全部样本保留。上述时间包含 socket 收发，不是单次 syscall、
完整 FUSE、GC CPU 或 XFS 收益。

候选全仓及显式 fork fuse/fs 测试通过：2,310 个叶子 PASS、30 SKIP；vet
通过；相关三个包 race 为 193 个叶子 PASS、27 SKIP。随后首次真实挂载
`COMPACTFS_TEST_FUSE=1 go test -run '^TestMounted' ./export/fuse` 返回 1：
173 个叶子 PASS、1 FAIL、无 SKIP。它不是完整 xfstests。

## 首次失败与后续边界

失败叶子为 `TestMountedExclusiveMetadataParentLateWireReply/pebble/suppress-parent-fence=true`。
父目录 Nlink 从 2 变成 3、时间变化，但通知计数从 0 变成 2，原断言要求
恰好增加 1。该负控在计数后直接返回 OK，没有调用实际 Server 通知；这个事实
只能缩小观察范围，不能证明候选无关、已有 flaky 或首次请求确实返回过 EINTR。
原运行没有逐请求 Unique/status 记录，**原因仍未确定**。

失败后停止执行，没有改测试重跑或补性能样本。终态全部自有进程组清空，
mountinfo 与 QA 前一致，两树全部 1,573/1,574 个源码项目及产品 ELF 未变。
基线 ELF SHA-256 为 `5846eaaf1eb6be29860e848b690c14d228caf60db01f87baa5963f83e26c1d15`，
候选为 `3a5ba1885781345464d41f0961c3d3f00a6e7ffee4dd0a169b7fb6881ec4efac`。

后续必须另建诊断输入，检验标准库 EINTR 重试与每次原始请求的 fence 归属；
受控注入也不能追认本次异常的实际原因。只有正确性资格通过后，才能另行进行
完整 FUSE/XFS 对照。主仓库运行时、安装二进制、生产挂载和配置均未修改。

后续独立的[父通知重试测试修复](metadata-parent-wire-retry-validation-20261116.md)
证明了受控 EINTR 下的 API 重试反例，并通过新夹具的完整晚回复回归；本次候选
资格失败仍保留，原因未追认，通知候选仍须另建完整资格与性能验证输入。

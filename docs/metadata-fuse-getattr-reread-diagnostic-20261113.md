# 目录 GETATTR 有界重读：停止候选（2026-11-13）

受控内核窗口证明一次重读有可续租的正确路径，但自然 P16 资格的两组配对均未减少独立 GETATTR，未达到每对至少减少5%的预定门槛。停止本轴，不做正式性能矩阵、调参、profile或产品合入。主线运行代码、依赖和生产未改变；本轮不是XFS对照、吞吐达标或上限证明。逐行计数、命令及完整SHA见[机器记录](metadata-fuse-getattr-reread-diagnostic-20261113.json)。

## 外部候选与内核资格

基线为 `7fb0161024728d43a3422885f27bca39601b2b03`。仅外部诊断ELF通过 `COMPACTFS_DIAGNOSTIC_GETATTR_REREAD=0|1` 切换：具体本地 `*core.FileSystem`、exclusive、首次成功的目录GETATTR、未置FH标志且FH为0，首次epoch校验失效后，若新stamp已无active修改，最多再调用一次完整bridge读取。二读使用独立AttrOut；错误或再次重叠均保留首次success与TTL0。不新增等待或重试循环，不删除通知、default_permissions或修改写确认边界。

同一个内核GETATTR的原始 `attr_version` 不会因用户态二读而更新，参见上游 v6.12 的[请求版本捕获](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L1254)与[旧版本过滤](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/inode.c#L327)；未完整审计宿主vendor补丁。四个native受控窗口在baseline/candidate两模式下，普通及race各8叶通过；表中为“内部bridge读取次数 / 最终用户态TTL / 随后普通fstat新增协议GETATTR”。普通fstat不含FORCE_SYNC，属性同时与core核对，不能只凭输出1小时TTL判定内核已续租。

| 窗口 | baseline | candidate |
| --- | --- | --- |
| 请求在parent prefence后发出，首读跨active，二读前修改系统调用已完成 | 1 / 0 / 1 | 2 / 1h / 0 |
| 原请求早于prefence，即使二读已新鲜 | 1 / 0 / 1 | 2 / 1h / 1 |
| 首读返回时修改仍active，跳过重读 | 1 / 0 / 1 | 1 / 0 / 1 |
| 最后校验及二读完成后，外层暂停wire回复，再完成M2 | 1 / 0 / 1 | 2 / 1h / 1 |

最后一窗M2期间另有1次GETATTR，可能来自权限检查；这里只证明晚回复不会留下旧租约，不能将正确性单独归因于prefence。已有三引擎parent late-wire通知正/负控普通及race共12叶另行通过，12个负控窗口实际观察旧租约。两组共28个fixture均正常卸载并join，4个测试进程exit0。

三个受影响包 `export/fuse`、`fs/core`、`cmd/mount` 的完整普通/race检查各记录496个通过事件（含父组）、3包通过、26个可选跳过、0失败；未强制禁用Go测试缓存，不冒称全仓或完整xfstests。纯Go产品与普通/race测试ELF构建通过。

## 自然请求数资格

四个新native卷，P16按AB/BA运行；同一外部ELF SHA `525bcd3e9fe0c4317bf023da5d299e7317e631834c231633fdaf8336af77e118`，原helper SHA `8f2394d95a47cb47423e94effe2b97a20b7ae2deb7b6b2e985929e0de14460d5`。每卷100,000个稳定空文件及32,768个新空文件，每个名字只执行一次unlink。CPU0–7、daemon/helper GOMAXPROCS8，仅helper设 `asyncpreemptoff=1`；raw4MiB，关闭history/staging/writeback/自动备份，保留exclusive一小时TTL、default_permissions、noatime及默认PLUS。

| 配对 | baseline协议GETATTR | candidate协议GETATTR | 减少比例 | candidate重读 / 二读成功 / 稳定用户态TTL |
| --- | ---: | ---: | ---: | --- |
| 1，AB | 65,495 | 65,496 | −0.001526834% | 12 / 12 / 12 |
| 2，BA | 65,489 | 65,505 | −0.024431584% | 59 / 59 / 59 |

131,072次unlink全部成功、0错误，API窗口约1.06–1.14秒，仅为资格短窗，不据此报告吞吐变化。LOOKUP增量均为0，二读error/invalid均为0；71次稳定用户态TTL不等于自然流量中71个内核租约被接受。GETATTR是aggregate计数，未逐次绑定NodeID，不能直接认定全部是parent查询或据此分解性能差距。

每例完整preflight、末尾真实目录fsync、删除后全量校验与fresh daemon无reseed重开验证均通过，并与API计时分开。主代和重开共8代，均显式Wait、ServeDone、tail Sync及进程wait0，4次重开全量校验通过；这不是断电测试。36对utility日志、808项绑定及生产文件、`/cpfs`签名、自有PID/socket/mount守卫通过。

## 保留的失败与证据

最初自然attempt在任何Popen前因诊断socket父目录尚未创建而被预检拒绝，0代daemon、0条helper命令、0次API；原runner/readiness/raw保留。后继run-02仅预建owned HOME父目录并使用新owned run，核对primary107B/fallback84B，产品源码、ELF和helper不变，没有重放已执行的删除。另保留最初accounting断言漏新增BridgeCalls=1的失败；修正期望后完成上述三包检查。baseline late-wire旧Nlink断言错误在任何实际挂载前已修正。

证据根 `/data1/compactfs-getattr-reread-z66oyshk`：自然raw `natural-run-02/results.json` SHA `f938f00a5a3384c004a558e848e87afc7a55ce2b43b185f630f8f8485eac11e2`，内核raw `kernel-results.json` SHA `ed703f15c725fad09453f22d07072bed821f503c0ed5e0049d3955f86c2c6866`。冻结摘要、原始失败、补丁和资源清理记录的引用保留在JSON；不与此前[TryGetattr触发诊断](metadata-fuse-trygetattr-diagnostic-20261113.md)或[内核缓存性能结果](metadata-kernel-cache-validation-20261113.md)合并分母。

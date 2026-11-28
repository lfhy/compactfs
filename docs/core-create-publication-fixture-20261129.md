# CreateFile 拓扑夹具等待 RAM 发布（2026-11-29）

本步只修 `fs/core/create_topology_test.go` 的事件顺序。`notifyUpdateEngine.reached` 代表底层事务返回，早于 `Namespace` 发布 inode/dentry RAM 索引；原测试在这个合法窗口立即 `Lookup`，会错误报告已提交名字不可见。改为先通过既有 `Namespace.ViewPublished` 等待 RAM 发布，再执行原 `Lookup`。所有原断言、`openMu` 句柄门、四种 topology mutation 和 250ms 阻塞检查保留，生产 Go、模块、API、格式与同步边界不变。

实现与验证在独立 worktree 完成。父提交为 `dc2205610cd9f5d39a1dbca3b603a55bca81522f`；主树后续恢复验证须重新绑定合入后的来源，不能把本次隔离树六 QA 回填为此前原 full PASS。

## 原失败与源码因果

撤回 native checkpoint 性能候选后的原 full QA 失败保留在 artifact 的上一层 `restored-qa-v1/full.log`（SHA-256 `4c1106abe470729c44f4b68a215bd4d2ae738044309626c81eaabd83d2523f89`）：`TestCreateFilePublishesHandleBeforeTopologyMutation/unlink` 在旧第201行报告 `committed dentry is not visible: metadata record not found`。该次具体调度没有内部 trace，以下是源码可达性与另行控制时序的证据，不能称已观测原 full 的全部内部交错。

- [Engine 包装器与本步夹具](../fs/core/create_topology_test.go)在底层 `Engine.Update` 后关闭 `reached`，此时 `Namespace.createSized` 尚未返回 `store.applyCreate`。
- [Namespace 创建路径](../fs/meta/store.go)先提交底层，再取得 `n.mu` 发布 inode、父属性及 dentry；普通 `LookupAttr` 只读 RAM，不等待 `mutationMu`。已存在的 [publication 回归](../fs/meta/publication_test.go)明确验证 Update 返回前 RAM 可以仍是旧态。
- [CreateFile](../fs/core/file.go)仍从创建前持 `topologyMu.RLock` 到 `registerOpenLocked` 完成；本步没发现该生产路径的缺锁。这里不能把“事务已完成”当作“Namespace 创建方法已完成”。

[ViewPublished](../fs/meta/publication.go)取得 `mutationMu` 独占锁，等待已准入的 create 结束 RAM 发布，回调完成即释放。测试此时继续持 `openMu`，所以首个 Handle 仍未注册；topology mutation 在回调结束后才启动，不能借 publication 锁替代原 `topologyMu`。空 fixture 没有既有 Handle，回调内 Lookup 不反向等待 `openMu`，创建也在进入句柄注册前释放 Namespace 修改门禁。本步未增加 goroutine 或资源所有者。

## 强制窗口与原边界负控

隔离 artifact 为：

```text
/srv/compactfs-xfs/disk4/cpfs-native-checkpoint-screen-20261129.35c2opfi/core-topology-fixture-step
```

`focused.py` 构建并保留八个实际 test ELF；普通 `CGO_ENABLED=0`、race `CGO_ENABLED=1`。Go JSON Output 先按 Test 拼接，以下只数四个子例叶事件，不把父测试重复计作操作。

| 执行 | normal | race | 实际断言与范围 |
| --- | ---: | ---: | --- |
| 原 fixture + 强制成功 Engine.Update 后暂停 | 4 FAIL | 4 FAIL | 四叶均是原 `committed dentry is not visible`；无 DATA RACE |
| 修复 fixture + 完全相同的暂停门 | 10轮/40 PASS | 10轮/40 PASS | 仅差 ViewPublished join；20ms 控制暂停后释放，再完成真实创建与 mutation |
| 修复 fixture，无 overlay | 20轮/80 PASS | 20轮/80 PASS | 四种 topology mutation、句柄存活与 close 原断言全部通过 |
| 仅去掉生产 CreateFile topology 读锁的 overlay | 3 FAIL、1 PASS | 3 FAIL、1 PASS | rename-over/unlink/remove-inode 在原末尾 Handle.Stat 存活断言失败；rename 仍 PASS |

最后一种负控没有在提前 mutation 断言失败：其他 `openMu` 路径仍能暂时排队，但缺少 create+open 原子保护后，三个目标 inode 在首个 owner 安装前被删除。只按实际三个失败叶陈述。强制 RAM 窗口的 overlay 仅增加 Engine 返回门、异步采样与 owned creator 失败收尾，old/fixed 使用同一调度；原断言没删改。控制暂停是测试调度，不是 fdatasync 故障、磁盘损坏或吞吐证据。16 个 build/run stage 全部符合预期退出码，未重跑选样。

## 来源、六 QA 与实际 ELF

冻结输入仍为1417个 Go/root module 文件，canonical SHA-256 `0a7465381bcd505491af90cbc10103333d609c6acd1c5f0b82b0bbf2bdf3c402`。与父提交逐字节比较，730个生产 Go/root module 输入全部相同；唯一 Go 差异是已有测试 `+8/-1`，文件 SHA-256 `8b86733beb2d090325df8732e2d1e07e512e4431ded09d340debfe0e3ff1f212`。focused、六 QA 与当前隔离树 Go 来源相同。

所有命令工作目录均为 artifact 的 `checkout`；`GOWORK=off`、`GOMAXPROCS=4`、`TMPDIR=/srv/compactfs-xfs/disk4/tv32`，复用既有 disk4 `cpfs-weighted-entry-decode-20261128.ty3_7lpa/go-cache`，没有修改全局 Go 配置。

| 门禁 | 实际 argv（省略可执行文件路径） | CGO | wall 秒 | 退出码 |
| --- | --- | ---: | ---: | ---: |
| gofmt | `gofmt -l fs/core/create_topology_test.go` | 0 | 0.003653771 | 0，输出为空 |
| affected | `go test -count=1 ./fs/core` | 0 | 6.104757583 | 0 |
| full | `go test -count=1 ./...` | 0 | 80.569229600 | 0 |
| race | `go test -race -count=1 ./fs/core` | 1 | 10.978068225 | 0 |
| vet | `go vet ./...` | 0 | 2.793518827 | 0 |
| build | `go build -trimpath -o $ARTIFACT/compactfs .` | 0 | 1.310848191 | 0 |

六门禁 wall 合计 `101.760076197s`。required 产品 ELF SHA-256 `b3547e39aff5cbdeec70ce4e4e7227d5c9b32f2216c98467dec69a5e8c90a5ff`，仅构建保留，没有作为本步产品/性能服务运行。独立解析 ELF `.go.buildinfo` 并与 `readelf` 对照：Go1.26.0、linux/amd64、CGO0、trimpath；该产品与八个 test ELF 实际均无 `vcs.*` 字段，不能凭父提交预填 stamp。完整输入/实际 argv/env/log SHA 与 ELF SHA 共同绑定来源。

`completion-audit-v1.py/json` 对上述事实完成62项本步结果复核、58个引用，0失败；JSON SHA-256 `871b7af4e64a598192d2176f63c0975dbf20a74bba49ce0c02ea07130188df7d`。这是本步执行者的来源/结果复核，不冒称另一审核人的独立运行。首次复核错误地假定产品必须有 VCS 字段，抛出 KeyError 后修正为实际字段，保留 `audit-initial-buildinfo-assumption-v1.txt`；没有改 Go、ELF、raw 或重跑 QA。`source-before-v1.json`、`source-after-focused-v1.json`、`source-after-qa-v1.json`、`focused-results-v1.json`、`qa-v1/results.json`、`build-binding-v1.json` 及全部原日志保留。

## 后续边界

这一步只消除合法 RAM 发布窗口引发的夹具误判，没有生产优化或新性能资格，也不覆盖原恢复 full FAIL。此前 native checkpoint 候选固定 screen 的 `NOT_ADOPTED_FIXED_SCREEN`/`success=false` 与全部原样本不变，不再追加性能样本、放宽门槛或复活候选。本步 focused 至多320次创建尝试和248次 topology mutation；一般功能 QA、测试调度与 Build 不计作 benchmark 样本或正式百万级资格。

下一步对合入后的最终主树重新冻结恢复验证。历史20.5397倍写差距、当前正式/百万复验、跨物理机、掉电、迁移与在线重建仍按原范围 OPEN。

root 复核后还执行了用户指定的精确构建命令 `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`，exit0，wall 1.330441962 秒，实际 ELF SHA-256 `b3547e39aff5cbdeec70ce4e4e7227d5c9b32f2216c98467dec69a5e8c90a5ff`。此补充见 `required-bin-build-v1.json/log`；它不替换前述六 QA 或原审计冻结的 ELF。

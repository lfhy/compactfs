# Files getattr/unlink 测试顺序修复与验证记录

本步只修复 `read_pin_lifecycle_test.go` 的并发夹具：让原测试明确在删除完成后读取命名空间，继续要求 `ENOENT`；另加受控正例，允许读取与尚未提交的 unlink 重叠时返回原 inode。没有修改生产 Go、API、协议、卷格式、Sync、quorum 或 RF3。

旧夹具在冻结基线上 normal 为 **200 PASS**，race 为 **193 PASS、7 FAIL**。新两个测试各重复 200 次，normal/race 分别 **400 PASS**；本步六项 QA 全部 exit 0。独立审计 **44/44 检查通过、32 个引用**。这些结果只覆盖夹具及所列验证，不授予 Acquire 性能候选完整 QA 或端到端资格。

## 来源与隔离

本步 artifact 为 `/srv/compactfs-xfs/disk4/cpfs-read-unlink-fixture-20261129.22pi61lm`，隔离 worktree 为其 `checkout`，父提交是 `490267ec4db06c893b229d9a6d8d004c48890235`。本文写于最终审阅、提交与合入之前，不预填本步 commit，也不声称主工作树已 clean。

Go/module 冻结范围是 Git 记录及未忽略新增的全部 `.go`、`go.mod`、`go.sum`，不包含本轮 Markdown：

| 冻结对象 | 输入数 | canonical SHA-256 |
| --- | ---: | --- |
| 父提交与原基线 | 1415 | `110d4d38ca870bc0538bd9329b55e5b82edadcd8c0ba629b76523a88ea4eca81` |
| 本步修复 | 1415 | `45d741960edd32c5b37c8338cdb884bf863a057cd5b1b469f25ffd742ee8f74c` |

唯一 Go 变化是 [read_pin_lifecycle_test.go](../fs/cluster/files/read_pin_lifecycle_test.go)，`+109/-14`，SHA-256 为 `18cb82b031dc8c5c54a803188cfc1ba2dd65d9bb038665e40ca246fa74b067a0`；原文件为 `d7ee61502868a4f372dff4380e467b546a5af8f4e57fa6a29193a892cede49f0`。独立审计从实际父提交 Git 对象逐项比较，730 个生产 Go/module 输入完全相同，其他测试文件也未改动。

## 原断言缺少什么顺序

生产 [handleSharedStat](../fs/cluster/files/server.go) 每次等待后重查共享文件；发现缓存正在 retiring 或已经移除时，在释放状态锁后调用 `FileSystem.GetAttr`。[handleUnlink](../fs/cluster/files/unlink_operation.go) 则先退休零引用缓存、执行 `CloseLocal` 并删除缓存，最后在锁外调用 core `Unlink`。缓存退休与命名空间删除之间存在合法窗口。

原 `TestReadLifecycleWaitingGetattrRechecksUnlink` 启动两个并发请求，先接收 unlink 结果，再接收 getattr 结果。但接收结果的先后不能约束此前已经执行的命名空间读取：getattr 可以在 core 删除前读到 inode 101，回复留在带缓冲的 channel 中；随后 unlink 成功，测试再取出旧回复，原 `ENOENT` 断言便失败。这种重叠读取可以在线性化到删除之前时成功。

原日志实际记录的是 inode 101、`Errno:0`、`err:<nil>`，没有 `WARNING: DATA RACE`。旧日志没有逐次命名空间线性化事件，不能事后声称七次失败都直接记录了读取先于删除；静态顺序审查和新增受控正例证明了原断言允许的合法反例。没有据此修改生产生命周期路径。

## 新夹具与资源所有权

`readLifecycleFS` 新增可选的 `GetAttr` 和 `Unlink` 开始/放行门。nil 保持原有假 FS 行为；新增开始信号由 `sync.Once` 关闭，删除状态与计数仍使用 atomics。

原 waiting 测试保留初始文件锁与 `Lookup` 门：先确认 getattr 已准入，再让 unlink 持状态锁停在 Lookup。释放文件锁和 Lookup 后，unlink 在放开状态锁前标记 retiring，等待中的 getattr 因而必须重查并转到命名空间。新 `GetAttr` 门在读取删除标记前暂停；测试先等待 unlink 成功、`CloseLocal=1`、`Unlink=1` 和真实假 FS 删除标记，再放行 GetAttr。最终仍严格要求 `ENOENT`，并在放行前后检查未进入 `DataFile.Stat`。

新 `TestReadLifecycleGetattrOverlapsUncommittedUnlink` 把假 FS 的 Unlink 停在 `CloseLocal` 与缓存移除之后、删除标记发布之前。这时 getattr 必须经命名空间成功返回 inode 101，且不能调用已关闭共享文件的 Stat；放行 unlink 并确认成功后，再次 getattr 必须返回 `ENOENT`。该正例中的“提交”指假 FS 删除标记发布，不是新增 Raft 或磁盘持久性证明。

两例均使用有界 context。所有新异步 worker 在启动前计入 WaitGroup，并向容量为 1 的结果 channel 发送；cleanup 先释放全部门和本测试持有的文件锁，再取消并等待 worker。夹具直接构造内存 Server，没有创建 RPC listener 或服务后台进程；`handleSharedStat` 自己停止等待 ticker。独立静态审查未发现必须修的问题；静态审查本身不作 runtime PASS。

## 原始失败与修复重复验证

旧测试使用原性能 artifact 中未修改的冻结基线，固定 `-count=200`、`GOMAXPROCS=4`，没有选取通过样本：

| 来源 | 测试 | normal | race |
| --- | --- | ---: | ---: |
| `old-*-v1.jsonl` | 原 waiting 测试 | 200 PASS | 193 PASS、7 原断言 FAIL |
| `fix-*-v1.jsonl` | 修复 waiting 测试 | 200 PASS | 200 PASS |
| `fix-*-v1.jsonl` | 新 overlap 正例 | 200 PASS | 200 PASS |

新定向命令是 `go test -json [-race] -count=200 -timeout=180s -run '^TestReadLifecycle(WaitingGetattrRechecksUnlink|GetattrOverlapsUncommittedUnlink)$' ./fs/cluster/files`，normal/race 进程分别 exit 0。独立 Python 审计逐个实际 Test run 拼接 Go JSON 的 `Output` 碎片，核对 400 个终结事件、每例各 200 次、无 FAIL/SKIP，以及完整源码前后相同；没有把相同测试名的 200 次输出合成一次。

触发本步的 Acquire 候选原九包 race QA 也保留：Files 的 waiting 测试 FAIL，其他八包 PASS，进程 exit 1；该日志 SHA-256 为 `3a0804220c66cbd30ae9e97a250ef58def7537d7eaef35abea0be7a5523196cf`。该次完整候选 QA 的最终状态仍是 **FAIL**，不能被本步夹具 QA 覆盖。

## 本步六项完整 QA

全部使用 `GOWORK=off`、`GOMAXPROCS=4`、disk4 `TMPDIR=/srv/compactfs-xfs/disk4/tv32` 和记录的隔离 GOCACHE；普通测试、vet、产品 build 为 `CGO_ENABLED=0`，race 为 `CGO_ENABLED=1`。各门禁源码前后均为上列 1415/`45d741…`，原始 argv、显式 env、日志 SHA 留在 `qa-v1/results.json`。

| 门禁 | 实际 argv | wall 秒 | 结果 |
| --- | --- | ---: | --- |
| gofmt | `gofmt -w fs/cluster/files/read_pin_lifecycle_test.go` | 0.038382118 | exit 0，源码不变 |
| affected | `go test -count=1 ./fs/cluster/files` | 19.760626871 | PASS |
| full | `go test -count=1 ./...` | 77.239632525 | PASS |
| race | `go test -race -count=1 ./fs/cluster/files` | 49.367157883 | PASS |
| vet | `go vet ./...` | 2.684099894 | exit 0 |
| build | `go build -trimpath -o bin/compactfs .` | 1.202964871 | exit 0 |

保留产品 ELF SHA-256 为 `2995137cd9b75e5d621e85e697569afa2214e25f51ffb99ffb1841531ae6aca3`。独立审计在自身进程中解码 ELF 内联 Go buildinfo，与 `build-binding.json` 文本逐字一致，确认 Go 1.26.0、`CGO_ENABLED=0`、`-trimpath=true` 和实际 module path。**ELF 没有任何 `vcs`/`vcs.*` 字段**，不能声称其内嵌父提交或 dirty 标记。父提交关系由实际 Git 对象比较、冻结源码和 QA harness 记录支持，不由嵌入 VCS 字段证明；未推测字段缺失的原因。

本步只有测试夹具变化，未另跑产品网络门禁，保留 ELF 也未作为产品进程运行。没有借用历史网络 PASS 为本步新增资格。

## 独立审计与证据索引

以下文件均在本步 artifact 内，原始日志、失败和旧版本保持不改：

| 文件 | 作用或 SHA-256 |
| --- | --- |
| `source-review-v1.json` | 七项只读静态审查，无 must-fix；`718a1710ed1596c44478a2f9e3389cdd3d0548473072d4a3ba7a4a20be061e18` |
| `old-repro-v1.json`、`old-normal-v1.jsonl`、`old-race-v1.jsonl` | 原测试 200 次 normal 与 200 次 race，含全部七次失败 |
| `fix-normal-v1.json`、`.jsonl`；`fix-race-v1.json`、`.jsonl` | 新两例各 200 次、源码前后绑定及原始 Go JSON |
| `source-before.json`、`source-after.json`、`qa-v1/`、`build-binding.json` | 六项 QA、完整输入清单及未执行的产品 ELF 绑定 |
| `targeted-audit-v1.json` | 28/28 检查、21 引用；`33b5549a449d7d62abfd00122480ae3b29bf9ab308122cdbc9dc8f640e3597d6` |
| `fixture-completion-audit-v2.json` | 44/44 检查、32 引用；`89662e099ed3f150199b5d0ea99c094530fcebcb775ba0e7c9717c44c799975a` |
| `independent-audit-v1.py` | 最终只读审计脚本；`1b4baebacc3f36d680c6739281a3df9db2552201bc5590bdd9803c50aa4ee0fc` |
| `independent-evidence-refs-v1.json` | 各版报告/脚本引用；`b721678e2cd74357ae7c464fa0560c3247b1155ba6634f7810e6a2d0c97c951b` |

首次 completion 审计额外假定 ELF 含父提交和 dirty 字段，因此该项失败；`fixture-completion-audit-v1.json`、其明确命名的备份和初始脚本精确字节均保留。v2 据真实 ELF 改为核验“无 VCS 字段”并陈述绑定限制，没有修改源码、日志或重跑 Go。其余 43 项原已通过；审计版本纠正不写成产品修复。独立审计只运行 Python 和只读 Git 对象/文件检查，没有运行 Go、负载、服务或资源清理。

## Acquire 候选与下一步门禁

主工作树的 scalar Acquire planning 候选仍未提交。独立审计时，其 `manager.go` 与新增 `acquire_planning_test.go` 与原 1416/`d1a8e7b521948c427d74a79180be0dcae0c2942b825dea63fa33b04faa0a49ed` 清单一致，主树 Files 测试当时仍为旧 `d7ee…`；这些是合入前的观察，不声称后续主树状态或本步提交哈希。

候选原 artifact 为 `/srv/compactfs-xfs/disk4/cpfs-acquire-borrow-plan-20261128.onwbq0k2`。完整 QA 为 FAIL，E2E **尚未开始，零 case**。本步夹具修复须先独立审阅提交；后续再从包含修复的最新干净提交建立新的性能基线，重新绑定 baseline/candidate 源码、ELF、micro 机制准入及完整 17 项 QA。不得静默沿用旧 490 性能比较，不覆盖原失败或用本步六 QA 代替候选门禁。

原预声明矩阵和阈值保留：三对 c1/c8、12 个独立新 case，顺序 B/C、C/B、B/C；每 case 64 文件 warmup、1000 次 4 KiB raw 写和完整读回、1 MiB chunk、backend `Sync(true)`、三等权 weighted Meta、三 RF3 Data、独立 Auth/Gateway、`GOMAXPROCS=2`/`GOGC=200`。c1 配对吞吐改善的未舍入中位数须至少 5%，且至少 2/3 对为正；c8 中位回退不得超过 5%，全部校验零失败。micro、功能、E2E 合计预算仍受原 1,000,000 次总上限约束。不得选样、重跑找通过、改矩阵或调整门槛。

历史 [正式旧/新记录](old-singlewriter-qualification-8cd3639.md) 的 10k 写为 107.676 对 2211.629289 ops/s，**20.5397 倍差距仍 OPEN**。本步不提供新性能结论；正式当前资格、current-HEAD 百万级复验、HashiCorp WAL/native 转换与 operator fence、在线 RAID/EC 重建写、跨物理机与掉电验收继续 OPEN，见[验收总表](multiwriter-acceptance-matrix.md)、[环境](multiwriter-environment.md)和[最终报告](multiwriter-final-report-20261124.md)。

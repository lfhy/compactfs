# old/current 累计文件与记录预算（2026-11-30）

当前 HEAD 的原定 **3×(1k、10k) 不得启动**：只计完整 workload 的逻辑操作及 measured create 在 leader 上的两类日志，就至少 **1,031,097** 条，已经超过累计 1,000,000 文件/记录上限。这里的单位是文件/操作记录，非字节。拆目录、逐 case 清理或分多次调用都不能降低累计数。

[`compare-old-singlewriter.py`](../scripts/compare-old-singlewriter.py) 新增 `file_record_floor`。`execute()` 首行在创建运行目录、构建 ELF、启动 workload 之前拒绝已知超限矩阵；直接调用执行器也受约束。默认 rounds/scales、拓扑、确认边界、CLI 与旧 verifier 不变。dry-run 仍可记录完整默认计划，并标出 `known_exceeds_limit`；它不启动负载。

## 可证明的下界

令 P 为所有声明 case 的 scale 总和，C 为 case 数，W 为各 case 的 `min(scale,64)` 总和，S 为各 case 的 `ceil(scale/verify_every)` 总和。固定 oldcmp profile：

| 必须发生的记录 | 数量 |
| --- | ---: |
| current 全部 stage | 17P + 10W |
| legacy 全部 stage，含 verify-empty 与三组 sampled readback | 12P + C + 3S |
| legacy warmup，含目录 list | 7W + C |
| 双端 logical 合计 | 29P + 17W + 2C + 3S |
| 仅 current measured create 的 leader Authority entry + Raft command | 2P |

current 的 [`create` worker](../scripts/benchmark-multiwriter-client.go) 每次成功创建唯一名字，经 core/meta → [`replica.Engine.Update`](../fs/replica/engine.go) → Authority.Transact(namespace) 记录独立命令。当前无 namespace create command 合并、去重或该 profile 的 journal compaction。这里只计发生提交的 leader，不假定两个 follower 均已 Apply。

3×(1k、10k) 的 P=33,000、C=6、W=384、S=519。因此 logical=965,097，加 leader create 双日志66,000，下界=**1,031,097**。还没有计其它命令、其它副本、全部 native KV、Data 文件、源码、构建产物、日志和报告。

floor 低于上限时只返回 **`not_proven`**，不授执行资格或完整预算 PASS。比如 3×1k 的 floor=96,414；实际运行之前仍需独立保守上界及运行控制。默认 3×(1k、10k、100k) 保留为原声明，但同样被执行预检拒绝。此步没有运行新 benchmark，也没有把更小矩阵改称原范围通过。

## 留存证据与验证

基线为 clean `1937686bc009db1ee56e89395d7d95bbceb1f9d8`。本步只改开发脚本/测试与维护文档，无产品 Go、分布式接口、wire/卷格式或持久化边界变化。

产物位于 `/srv/compactfs-xfs/disk4/cpfs-oldcmp-budget-20261130.rg26nfb_`。只读重开既有 `5a264c05` 的12份 raw，逐 stage 累加 operations 与 legacy warmup，独立确认965,097；原件逐文件 SHA 与实际 execute 拒绝结果保存在 [recount](</srv/compactfs-xfs/disk4/cpfs-oldcmp-budget-20261130.rg26nfb_/historical-recount-and-refusal.json>)，SHA `8310cb2434c6c192236c554492cfe4495b75c02386a619957186bdf91883608d`。没有补扫已删除的旧 current DB，也没有改写历史报告。首次只读 probe 错把 `rounds` 字典当列表，退出1/KeyError:0；修正遍历后重算，原失败见工具 stdout 及产物 `probe-failures.txt`，不伪称已有重定向 raw log。

主树所有下列检查实际退出0。CGO_ENABLED=0、GOWORK=off、GOMAXPROCS=4，TMPDIR 为本次 disk4 隔离目录；Go 源未改，不追加并发 race 测试。日志及命令/墙时在 [QA](</srv/compactfs-xfs/disk4/cpfs-oldcmp-budget-20261130.rg26nfb_/qa-results.json>)，SHA `f9cc6c8f602061ecbdada316a72328502e06e3d290fd531db6b5aa21f5dbf597`。

| 检查 | 实际结果 |
| --- | --- |
| gofmt -l 全部 tracked Go | 无未格式化输出 |
| compare-old-singlewriter Python | 51 tests，0失败 |
| 独立 formal verifier Python | 65 tests，0失败 |
| benchmark-multiwriter Python | 55 tests，0失败 |
| go test ./... | exit0，72.174619s |
| go vet ./... | exit0，0.542176s |
| go build -trimpath -o bin/compactfs . | exit0，1.291840s |

新回归覆盖超限拒绝发生在 mkdtemp/build/child 之前、默认矩阵不变、小规模 warmup/sample rounding、低 floor 不误报资格。纯 Go ELF SHA `5a7b73b71f1703dbabe5b5a578067aeeb09c285535402b00e0cc46ebc30e55cc`，本步未运行它作性能测量。

既有 [5a qualification](old-singlewriter-qualification-5a264c05.md) 仍保留其原 per-stage/per-domain 口径；旧 verifier 不验证本步累计 floor，因此历史 PASS 不等于新增总账合规。当前 HEAD 的正式复验与历史约20倍写差距仍 OPEN；已采纳的 [release/acquire 本机 A/B](files-release-acquire-screen-20261129.md) 保持其独立范围。物理跨机、掉电及完整生产迁移仍 OPEN。

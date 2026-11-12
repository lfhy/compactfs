# 挂载进程 RAM 元数据与 XFS 对照（2026-11-12）

本轮实现了挂载进程内的远端元数据缓存及无 ACK 失效、本地有序 RAM 目录、紧凑名字页和 inode 适配器复用。最终产品源为 `5688691cfc07c45f7157bc172ca6c7106e83858e`，纯 Go release SHA-256 为 `8bb475c689c09a9db1322c71d5fb7840d2ec0df2e251ff910f2a52a377064145`。

结果支持继续把热读放在挂载进程：最终回环远端实验中位吞吐提高约 8.66 倍；本地默认目录枚举提高约 32%，带属性枚举约 21%。宽集查询和修改仍明显落后 XFS，不能将这些结果称为整体追平。本轮没有替换 `/cpfs` 或 `/usr/bin/compactfs`，没有初始化块设备。

## 实际变化

- `617da88`：Namespace 每目录 AVL 与 inode/dentry 同时发布，分页不等待数据库 Barrier/Range。接受前看完整旧状态，接受后与 Lookup 同时看新状态。
- `8618053`：`files.Client` 缓存正属性、Lookup、目录页；认证长轮询消费有界失效，断连、RESET、实例/authority epoch 换代清空。TTL 和条目/字节预算统一在 option/CLI/TOML，三种导出可达，写入不等订阅 ACK。
- `aac8d4d`：紧凑名字页和适配器复用；该阶段默认 AUTO 的完整测量单独保留。
- `ac4f03b`：普通 RPC 不再序列化空变更 cursor，每请求 JSON payload 减少 94 字节。非零 cursor 编码和初始订阅语义不变；不据此声称吞吐增幅。
- `5688691`：默认保留 PLUS，AUTO 改为显式选项。本地两种格式均用紧凑名字页；PLUS 发出条目时由桥接 Lookup 取得新属性并登记引用，避免预组装整页属性后再次查询。FORGET 仍由 go-fuse 管理。

配置、所有权及一致性边界见[远端缓存](metadata-client-cache.md)和[本地 RAM 目录](metadata-ram.md)。本地仍全量加载 Namespace，不是有容量淘汰的目录缓存；远端 LRU 才有条目/字节预算。默认元数据引擎仍是 bbolt。

## 最终远端 FUSE 小对照

在同一进程的认证 WebSocket/HTTP 服务上挂载 strict/cache 两个真实 FUSE。1024 个稀疏热点文件，分别预热一次；4 轮 AB/BA 交错，每模式每轮 4096 次单并发 stat，合计 32768 次正式查询和 2048 次预热。逐项核对 inode、size、mode、普通文件类型，无错误。缓存 TTL=30s、8192 条、8MiB；远端内核属性/dentry TTL=0、数据 DIRECT_IO。Gate 是 context 检查，**没有测量 Raft quorum 或跨物理机性能**。

服务端使用 bbolt/Local、raw codec、64KiB chunk、2 workers、queue=8，无 staging/history/备份或 FPGA；文件为0–16字节的稀疏长度，计时不传输文件 payload，不测 fsync/持久吞吐。该小实验未固定 CPU 亲和性，不能与下文固定8CPU的本地矩阵合并比较。

| 模式 | 四轮 stat/s | 中位 stat/s | 每轮元数据查询 RPC |
| --- | --- | ---: | --- |
| strict | 2567 / 2542 / 2586 / 2534 | 2554.58 | 12288 / 12288 / 12288 / 12288 |
| cache | 10116 / 21957 / 22273 / 23974 | 22114.60 | 1814 / 0 / 0 / 0 |

中位比为 8.657 倍。strict 的每轮 RPC 包含 8192 GetAttr 和 4096 Lookup；cache 首轮为各 907 次，后三轮均为 0。一次预热遍历没有保证所有条目已常驻缓存，首个正式样本真实包含回填；缺少当时健康期/epoch/error 事件，不能断言回填的具体原因，也没有替换较慢样本。feed/Gate 单列，strict 窗口中也包含仍存活的缓存客户端后台轮询。

另一个客户端将文件从 3 改为 10 字节，修改确认约 0.178ms。strict 首次约 0.670ms 看到新值；cache 连续四次仍看到旧值，约 5.732ms 后看到新值。时间从修改开始算，仅为一次功能观测，不是 p99 或时延保证。它明确说明了无 ACK 模式允许短暂陈旧；不能称为跨客户端线性一致缓存。完整 core pending 属性事件、服务端活跃 inode 过滤及内核失效通知仍未实现，TTL 继续限制陈旧时间。

原始结果在 `/data1/compactfs-remote-meta-cache-final-o6xe2ax7`，绑定 clean `5688691` 的 145 个产品/module 摘要，构建及运行前后一致；10 份 worker 原始结果、校验、普通卸载/等待及所有资源关闭已独立复核。原 producer summary 在最后打印前取得自身 stdout 的空摘要，只有该 capture 摘要过时；原报告没有修改，退出后的 `final-manifest.json` 重新绑定最终 38 项实际文件。早期 dirty 工作树的 11.59 倍结果留在旧目录，未用作最终结论。

## 同盘 XFS 与本地 FUSE

三轮版本各使用相同的 6 个工具和完整 304 个正式样本、8 个准备样本；每个版本为 19 种负载 × XFS/bbolt/Pebble/native × 4 轮。基线源 `63ffec8`，AUTO 源 `aac8d4d`，最终默认 PLUS 源 `5688691`。目录分别为：

- `/data1/compactfs-meta-native-batched-hvlo8zif`
- `/data1/compactfs-meta-ram-auto-_vx_4zgq`
- `/data1/compactfs-meta-ram-plus-h5gl39mj`

hot=1024、wide=100000 空文件；查询每样本 100000 次，并发 1/16；修改每 fixture 5000 文件；目录 batch/page=256。raw/4MiB、CPU local worker=4、read worker=4、32MiB read cache、queue=32，无 staging/history/备份，sync-mode=backend。本地使用 kernel cached/write-through，默认 entry/attr TTL=1s；hot 查询前再预热。不 drop_caches，进程继承 CPU0–7、GOMAXPROCS=8，CPU未独占。

以下为 bbolt 四轮中位数，单位操作/秒；全三引擎 76 组的每轮值见[JSON](metadata-cache-validation-20261112.json)。

| 负载 | 基线 | 最终默认 PLUS | 最终同轮 XFS |
| --- | ---: | ---: | ---: |
| hot stat，P1 | 608745 | 614389 | 673708 |
| wide stat，P1 | 96138 | 102746 | 569649 |
| wide stat，P16 | 341650 | 379515 | 3404821 |
| wide 名字枚举 | 248925 | 328645 | 5582367 |
| wide 枚举并取属性 | 201689 | 243713 | 725707 |
| create，P1 | 16153 | 16588 | 75604 |
| create，P16 | 19915 | 19216 | 79841 |
| chmod，P16 | 119022 | 116233 | 2925444 |
| rename，P1 | 18501 | 18675 | 133548 |
| unlink，P16 | 30822 | 28323 | 68941 |

默认名字枚举约 +32.0%、带属性枚举 +20.8%；wide stat 约 +6.9%/+11.1%。修改有持平也有退步，不能声称整体修改提速。三个最终引擎名字枚举约 32.8–33.0 万项/s，差异小；单纯更换持久引擎未解决 FUSE 往返。hot stat 查询窗口的独立 Lookup/GetAttr 为0，wide 查询仍有大量独立 Lookup。最终 `ls -ln` 中位约 3.040s，XFS 为 0.402s，样本窗口仍有 100001 次 xattr 请求，不能把时间全部归于元数据库。

这些是空文件 API 返回吞吐。修改后的父目录 fsync 在工具的非计时校验之后单独记录，不把它加到 API-only 时间，也不当作逐文件 chmod 持久确认。计数覆盖整个工具及额外验证/fsync；PLUS 内部桥接 Lookup 不计入独立内核 LOOKUP 计数。`ls` 只核对退出成功，输出丢弃，未计行数。每轮结束普通关闭并重开，验证完整名字集合、唯一性、Info 成功及8个空 mutation 目录；没有逐项比较全部属性值。

版本之间是先后时段的复合变化对照，不是随机交错的跨版本 AB，也没有隔离 AVL、适配器复用和目录策略各自的因果份额。

## AUTO 的收益和回退

早期 clean `aac8d4d` 默认 AUTO 的 bbolt 名字扫描为 2176764 项/s，约为基线的 8.74 倍；三个引擎为 8.50–8.95 倍。内核请求从约 4170 次 PLUS 变为 983 次 READDIR 和1次 PLUS，减少了不需要的属性与 lookup 引用。

同轮 ReadDir+Info 却从 201689 降到 76322 项/s，三个引擎回退约 61–63%，额外出现约9万次独立 Lookup/10万项。先拿名字再取属性的负载无法仅凭内核启发式避免往返，所以最终默认保留 PLUS，显式 `--readdirplus-auto` / `fuse.readdirplus_auto=true` 才选择 AUTO。不能用纯名字收益代表全部目录工作负载；最终默认 PLUS 的 243713 项/s 已恢复并提高属性遍历。AUTO 数字属于其单独实测版本，不冒称最终所有配置均重跑完整矩阵。

## 正确性与验证范围

最终纯 Go `go test ./...`、`go vet ./...`、trimpath build 通过；files 全包 test/race/vet、共享 core/option/config 的相关 race 通过。meta 的队列反压、旧/新状态、取消、失败、加载重建及 Names/Full 对照覆盖保留。纯 RAM 256项分页微基准约 7.9–10.9µs/9472B/1次分配，完整属性页约 36.6–48.4µs/49152B/1次分配；仅为 Memory fixture API 成本，不能替代上面的 FUSE 数字。

最终 normal/race 两个冻结测试二进制各21个叶子通过、0跳过，包含 default PLUS/explicit AUTO × 三引擎的真实目录遍历（各10000文件×6轮）及两引擎 dot/seek/跨父 rename；其余覆盖格式切换、缓冲溢出、失败重试、Lookup复用和FORGET。

最终 `5688691` 的 xfstests 为 bbolt/Pebble/native 各27 PASS，合计81例，0 FAIL/NOTRUN/HARNESS，无重试。上游修订为 `d07dca72d2455f4ba8c660ad4c008541ccccb707`；用自有 private mount namespace/tmp、空 debugfs、无 scratch/loop 或块设备初始化。81份XML、162份挂载证据和正常关闭已审计，380个产品Go/mod文件与最终源完全一致。这是选定的27项元数据回归，**不是完整 xfstests 全部通过**。

历史失败保留：早期81次选例中，三次 generic/423 因夹具 socket 路径过长失败，短路径复验通过；最终短路径81例无需复验。一次较早 shared race 中，未启用缓存的在线备份用例遇到 Data HTTP403，无 race 告警；随后目标测试 race×3、整个 cmd/server race 均通过。失败发生在恢复前，既有短租约/重试时序是候选原因，具体原因未证明、未修复，不能把复测通过写成修复。

完整命令日志摘要、原始结果/独立审计/源码/二进制及清理证据的路径与 SHA-256 都记录在[配套 JSON](metadata-cache-validation-20261112.json)。所有自有挂载和测试进程已退出，生产 binary/config 与 `/cpfs` 标识保持原样。

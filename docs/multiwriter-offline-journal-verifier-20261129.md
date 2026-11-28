# Multi-Writer 离线 journal 验证工具（2026-11-29）

新增 [verify-multiwriter-journal.go](../scripts/verify-multiwriter-journal.go) 及其 [按文件测试](../scripts/verify-multiwriter-journal_test.go)，只用于已经停止的三 Meta weighted benchmark 留存目录。它以完整 Authority/Raft 应用链和 native 水位为判断依据，将 bbolt Tx.ID 与 scalar reference 差值保留为观察值。生产代码、API、格式、Sync、quorum、RF3及既有 benchmark/verifier 均未改；旧 Acquire screen 的[原始 FAIL/拒绝记录](writerlease-acquire-borrow-screen-20261129.md)保持。

两文件均带 `//go:build ignore`，不会进入产品或 `go test ./...`；验证必须显式列出两份文件，不能用全仓 PASS 替代工具测试。

## 使用范围与命令

工作目录和 cleanup/report 输入必须已经存在于 `/srv/compactfs-xfs/disk2/` 或 `disk4/`，路径需为 canonical 普通文件/目录。固定读取：

```text
<work>/meta-{1,2,3}/authority/authority.db
<work>/meta-{1,2,3}/authority/raft/weighted-raft.db
<work>/meta-{1,2,3}/namespace.db
<work>/meta-{1,2,3}/placement.db
```

只支持 original Entry JSON v1、从1开始的完整未压缩 weighted journal，以及上述 namespace/placement native marker；不支持 HashiCorp、已 compact 的日志、envelope v2或活服务。操作者先停止并保持所有相关 writer 停止，再提供 producer report 或独立 cleanup JSON。`work_directory` 若存在必须精确匹配；cleanup 必须报告至少8个 owned process、非 null 的空 `still_running_owned`，且 report 不得含 cleanup error。

以下变量由操作者指定到已有的自有 disk2/disk4 目录与新输出文件；本步没有再执行这些留存数据读取命令：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$audit_root/verify-multiwriter-journal" scripts/verify-multiwriter-journal.go
"$audit_root/verify-multiwriter-journal" -work "$work_root" -cleanup "$report_path" > "$audit_root/new-journal-observation.json"
```

工具只用 `bbolt.ReadOnly` 逐库打开，关闭后复核该库 bytes/SHA 不变。cleanup 是生产者声明，文件锁只覆盖当前单库；这不是跨12库原子快照，不检查实际全部进程，也不 fence 后来的 writer。JSON 的通过不代替独立运行身份、清理或完整性能验收。

## 实际校验与限制

- Authority 应用序号连续，original Entry 必须 canonical；逐项验证 epoch/incarnation/domain 非空身份约束、Hash 与 Previous 链、commit/abort decision。最终 `Last==Committed==Applied`、`Pending=false`、head hash 与按 committed decision 重算的 `DomainApplied` 精确一致。
- weighted Raft hard-state identity/version/checksum及全留存日志的 index、term、kind、canonical bytes/checksum均校验。只将 hard Commit 覆盖的 command 归入应用摘要，noop 不消耗应用序号；合法未提交尾不算已提交应用。
- commit 的 Decision 归一为空、abort 保持 abort，按序号与长度 framing 比较 Authority/Raft 全应用摘要及各域水位/操作计数；三份 Authority 原始 journal 摘要必须一致。
- namespace `clustermeta_applied_v1/namespace` 与 placement `format/authority-sequence` 的8字节 native marker必须精确匹配相应 `DomainApplied`。native 检查只覆盖水位，未校验全部业务 KV 或 RF3 payload；原始文件 SHA 在此主要用于内容不变绑定。

`tx_id`、`scalar_reference_tx_id`、`scalar_reference_difference` 不参与成败判断。现有 WAL-only range Apply 可合法改变事务次数；最终 Tx.ID 无法反推出实际分组、timed stage事务数或提速。每份 journal 有100万条读取上限，这也不是正式百万操作资格。

## 测试、旧留存案例与集成六 QA

原独立步骤在 `N/reader-tool-step` 留存 normal/race 各31个 PASS Test事件（28叶、0 SKIP）、四个实际成功 stage和 standalone reader ELF。测试使用真实 bbolt 格式库，每个 fixture有12库；正常三份不同 Tx.ID、commit/abort归一、hash/Previous断链、state/domain/native水位、Raft checksum/term/kind、无效cleanup、symlink及真实活 writer 文件锁等反例均严格断言；检查成功/拒绝后12库及cleanup文件 SHA不变。它们不是运行中的 Raft/RF3集群证据。

此前已停止的旧 A `pair-2/c8/candidate` 真实读取退出0：Authority Tx.ID为 `8783/8783/8782`，完整 journal/native条件兼容；12DB+report+summary共14输入的前后 bytes/SHA清单一致。该次原命令/log/ELF与前后清单仍留存，本次集成仅核对这些证据，没有重读旧DB或追加基准。它既不定位实际 Apply分组，也不把旧冻结 screen 的 FAIL 改成 PASS。

本步在主树父提交 `ea3011514cb4ad819d8bf53ab3ff27c94d17d6c3` 集成两份原字节：

| 新文件 | SHA-256 |
| --- | --- |
| `scripts/verify-multiwriter-journal.go` | `ca3973c406ced74e63cee1729095c8e665860769102f89f3fd09a9061ef9eeca` |
| `scripts/verify-multiwriter-journal_test.go` | `5117ab41056e490fc38363378c203434089ed13aa960532ecc7d2e4daa00ce31` |

原1417个 Go/root module 输入（含730生产输入）全部与父提交逐字节相同；仅新增这两份开发工具。最终1419输入 canonical SHA-256 `c27542c5b9479b85ed322b3c558ecd9dbe18a8f430a05bb13a6303062ae106c9`，六QA前后与当前Go来源相同。

所有门禁均在 `/root/compactfs`，`GOWORK=off`、`GOMAXPROCS=4`、`TMPDIR=/srv/compactfs-xfs/disk4/tv32`，复用既有 disk4 `cpfs-weighted-entry-decode-20261128.ty3_7lpa/go-cache`。普通 CGO0、race CGO1。表中 `FILES` 精确指上表两份文件，实际 argv/env/log SHA全部留存：

| 门禁 | argv | wall秒 | 退出码 |
| --- | --- | ---: | ---: |
| gofmt | `gofmt -l FILES` | 0.004616047 | 0，输出为空 |
| affected normal | `go test -json -count=1 FILES` | 1.413299208 | 0 |
| affected race | `go test -race -json -count=1 FILES` | 2.846919641 | 0 |
| full | `go test -count=1 ./...` | 66.916201290 | 0 |
| vet | `go vet ./...` | 0.523213137 | 0 |
| pure build | `go build -trimpath -o bin/compactfs .` | 1.242625227 | 0 |

集成 normal/race仍各31事件/28叶 PASS、0 FAIL/0 SKIP；六门禁 wall合计 `72.946874550s`。required product ELF仅构建保留，SHA-256 `18414443682de9f984c71c3e18235c70ab190f618aeccc18c3e6bd1cee27dfe6`；实际 `.go.buildinfo`/readelf为 Go1.26.0、CGO0、trimpath、`vcs.revision=ea3011514cb4ad819d8bf53ab3ff27c94d17d6c3`、`vcs.modified=true`。standalone reader ELF SHA `9906763c53cbce6a655b64a63b71e3ef7bd806b48514059099c7f722f5a989c3` 是旧独立步骤构建，不与产品 ELF混用。

集成证据在：

```text
/srv/compactfs-xfs/disk4/cpfs-native-checkpoint-screen-20261129.35c2opfi/reader-tool-step/integrated-qa-v1
```

`source-before-v1.json`、`source-after-v1.json`、`results.json`、`build-binding-v1.json`和全部原log留存；执行者的 `integration-audit-v1.py/json`完成29项来源/结果复核、29引用、0失败，JSON SHA-256 `f4d231c474c82660a4ea2f33d06415992928eba73a1e4c648d89b5dd48056b79`。没有新增 benchmark、产品服务、FUSE 或显式 netns门禁。

下一性能步骤仍须重新绑定实际来源、矩阵和原阈值，不能以修正离线模型授予采纳。20.5397倍历史差距、正式当前/百万复验、跨物理机、掉电、迁移与在线重建均保持原 OPEN 范围。

# Native migration plan CLI (2026-12-08)

## 目的

在 conversion receipt 之前，补上 operator 可执行的 native domain 规划入口。此前
`PlanNativeMigrationFromAuthority` 只有 Go API 调用，conversion 命令要求的
`--native-manifest` 无法由产品 CLI 产生。

```text
compactfs server migration-native plan \
  --authority-source <stopped source authority dir> \
  --destination-engine hashicorp-raft \
  --destination-version 1 \
  --domains <native domain input json> \
  --manifest <new canonical native migration manifest> \
  [--created-at <UTC RFC3339>]
```

## 输入文档

`--domains` 是有界（1 MiB、最多 64 条）的显式输入，不是已发布证据：

```json
{
  "format": "compactfs-native-migration-domains",
  "format_version": 1,
  "domains": [
    {"name": "namespace", "source_path": "/abs/stopped/namespace.db", "target": "namespace.db", "applied": 42}
  ]
}
```

加载器拒绝未知字段、重复 JSON key、尾随数据、空/重复 name、`..`/绝对/重复 target、
相对 source 路径；name 排序后交给 planner。

## 行为

1. 读取并校验 source Authority 的 canonical migration manifest，要求其 stable cut
   （`Last==Committed==Applied`）与 destination engine/version 匹配。
2. 对每个 source 文件取得 `utils.LockState`（独占 state lock）；已被其他进程持有时
   fail closed。这是“必须停机/释放 native DB”的显式门禁。
3. 重新检查普通文件、大小、mode、SHA-256，记录 operator 提供的 applied 水位。
4. 以 no-replace 方式发布 canonical `native-migration.json`，phase 固定为
   `prepared`；`--created-at` 为 operator-owned 整秒。

命令不写 destination 数据库、不启动 Raft、不安装 fence、不授予 serving。

## 与 conversion/fence 的顺序约束

conversion receipt 要求 `NativeMigrationID` 等于 durable fence 记录的 native ID。因此
生产顺序必须是“先得到 native plan，再安装 fence”，但 native plan 又要求 native DB
已停止/可锁定。当前真实产品的 Meta/Auth 进程同时持有 native DB 与 Authority，故仍需
一个停机后可安装 fence 的编排（例如先 fence+hold 退役 serving generation，再受控
释放 native DB 并完成 plan，最后校验 fence 记录的 ID 与 plan 一致）。本 CLI 不绕过
该约束：source 仍被持有时直接拒绝。

## 验证

`cmd/server/migration_native_test.go`：

- `TestMigrationNativePlanCLIUsesStoppedSource`：在与 conversion 相同的 stopped
  weighted fixture 上运行产品命令，发布 manifest 的 migration ID 与同输入规划一致，
  phase=`prepared`，`created_at` 采用 operator 值。
- `TestMigrationNativePlanRefusesOwnedSource`：先持有 source state lock，CLI 必须
  以 `owned by another process` 拒绝，且不留下 manifest。
- `TestNativeDomainDocumentRejectsMalformedInput`：重复 name、未知字段、`..` target、
  错误 version 全部拒绝。

```text
go test ./cmd/server -run 'TestMigrationNative|TestNativeDomainDocument' -count=3
ok  github.com/lfhy/compactfs/cmd/server  2.666s

go test -race ./cmd/server -run 'TestMigrationNative|TestNativeDomainDocument' -count=1
ok  github.com/lfhy/compactfs/cmd/server  2.112s
```

## 仍未闭合

真实三进程 capture→stop→native plan→conversion→seed→HashiCorp serving 全链；生产
supervisor drain 与上述 fence/native 顺序编排；跨机与掉电。本记录仅为同宿主单节点
fixture 的命令边界证据。


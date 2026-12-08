# Authority conversion receipt CLI (2026-12-08)

## 目的

把 weighted → HashiCorp 的非空 cut 转换从“只能由测试/库代码构造 receipt”推进为
operator 可执行的离线边界：

```text
compactfs server migration-authority-conversion plan \
  --authority-source <stopped source authority dir> \
  --source-capture <canonical source capture json> \
  --source-membership <canonical weighted membership json> \
  --native-manifest <prepared native migration manifest json> \
  --target-manifest <canonical hashicorp target manifest json> \
  --image-directory <existing dir for CPFSAIM1 artifact> \
  --receipt <new canonical receipt path> \
  [--created-at <UTC RFC3339>]
```

该命令只发布 CPFSAIM1 image artifact 与 canonical conversion receipt；不打开 native
数据库、不启动 Raft、不导入 weighted WAL、不停止任何进程、不授予 serving 或写权限。

## 实现位置

- `cmd/cluster/authority_conversion.go`
  - `PlanHashiCorpAuthorityConversion`
  - `AuthorityConversionSpec` / `AuthorityConversionResult`
- `cmd/server/migration_authority_conversion.go`
  - `server migration-authority-conversion plan`
- `cmd/server/command.go` 注册与帮助文本。

## 校验顺序（全部通过前不发布 receipt）

1. 所有路径必须显式、绝对、无 symlink；除 source membership 可位于 source 根内，
   其余输入之间不得重叠。
2. 加载 source Authority migration manifest，要求 source 为 weighted、destination
   为 `hashicorp/v1`。
3. 以严格 canonical reader 加载 native migration manifest，要求 phase 为
   `prepared`，并把它绑定的 stable cut 与 Authority manifest 逐字段核对。
4. 加载 source capture，并调用 `ValidateMigrationSourceCaptureAtSource`：capture
   内的 manifest/membership/fence/native ID/CPFSAIM1 必须与停机 source 的
   durable 证据一致。
5. 从独立 membership sidecar 加载 evidence，重做 at-source 校验，并要求它与
   capture 内嵌 membership 完全一致（避免 receipt 绑定一份、seed 再绑定另一份）。
6. 按 capture 的 `SourceFenceID` 读取 durable fence，要求 native/authority ID、
   source cut 与 destination 全部匹配。
7. 解码 CPFSAIM1 image，重做 migration-cut 校验。
8. 加载 target manifest 并绑定 Authority migration。
9. 用 native manifest 的受水位列构造 `AuthorityConversionDomain`（按 domain 名
   排序），native manifest 摘要使用其 canonical JSON 的 SHA-256。
10. 发布 image artifact（no-replace，精确重试幂等），再构造 receipt，并调用
    `ValidateAuthorityConversionReceiptForTarget`，最后 no-replace 发布 receipt。

任何一步失败都不会写 receipt；只有 receipt 发布前的 image artifact 可能已经落盘，
它是内容寻址、可复用且不含私钥的公开证据。

## `created_at` 语义

`--created-at` 为 operator-owned 的 UTC RFC3339 整秒。省略时使用当前整秒。receipt
与 image artifact 的 `CreatedAt` 都来自该值；精确重试必须复用原值，否则构造出的是
另一条转换事件，`no-replace` 发布会 fail closed。

## 发现的真实生命周期约束

conversion receipt 的 `NativeMigrationID` 必须等于 durable source fence 中的
native ID。测试 fixture 显式按以下顺序构造：

1. weighted source 产生业务 entry，得到稳定 image cut；
2. 停机后规划 Authority migration manifest；
3. 完成 native 文件规划（本测试使用独立 native 文件，不被 Authority 进程持有）；
4. 用该 native plan ID 安装 migration fence；
5. 发布 membership sidecar 与 source capture；
6. 运行 conversion 命令。

也就是说，“fence 先随便填一个 native ID，之后再规划 native”不可用于本 receipt：
seed/rollout 会拒绝。真实产品中 native 数据库由运行中的 Meta/Auth 进程持有，因此生产
编排仍需解决“先停止/释放 native DB 才能规划 native，但 fence 需要 native ID 且只能
由存活 Authority 安装”的顺序问题。这是生产切换剩余的编排缺口，不是本命令的校验缺陷。

## 验证

`cmd/server/migration_authority_conversion_test.go`：

- `TestAuthorityConversionPlanPublishesBoundEvidence`：单节点 weighted source 的
  真实 Authority + raft + durable fence，发布 artifact/receipt，校验 receipt×target
  绑定、image 字节等于 capture、native 摘要可重算；同 `created_at` 精确重试幂等，
  变更时间戳被拒绝且不改写已有 receipt。
- `TestAuthorityConversionCLIWiring`：`Command.Init` 拒绝缺参，完整 flag 走
  `run`，输出只含摘要字段。
- `TestAuthorityConversionRejectsDrift`：native 水位漂移、membership fork、
  non-`prepared` native phase 全部 fail closed 且不发布 receipt。

- `TestAuthorityConversionInspectBindsPublishedEvidence`：发布后 `inspect` 返回同一
  receipt 摘要；修改 payload 或 receipt 任一字节后 inspect fail closed，另一侧不变。

结果：

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run TestAuthorityConversion -count=3
ok  github.com/lfhy/compactfs/cmd/server  3.916s

CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run TestAuthorityConversion -count=1
ok  github.com/lfhy/compactfs/cmd/server  2.522s
```

## `inspect`（只读）

`compactfs server migration-authority-conversion inspect` 使用同一组路径参数（不接受
`--created-at`）。它重新加载 source manifest、capture、membership、native manifest、
fence、target、image artifact 与 receipt，比较 artifact payload 与 capture 字节，并执行
`ValidateAuthorityConversionReceipt`（constructor 级绑定）加
`ValidateAuthorityConversionReceiptForTarget`，不写入任何文件。用于 seed/first-start
前的独立复核；payload 或 receipt 任一字节变化都会 fail closed。

## 仍未闭合

- 真实三进程 weighted source 的 `capture-source` → operator drain → native plan →
  conversion → seed/first-start → 三进程 HashiCorp 消费整链；
- 生产 supervisor/operator drain 与跨机、掉电；
- 上述“fence native ID 与停机后 native plan”的生产顺序编排；
- 正式性能与 24h 保留演练。

本记录仅为同宿主单节点 fixture 的转换门禁证据，不构成跨机、掉电或生产切换结论。


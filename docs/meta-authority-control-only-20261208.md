# Meta Authority control-only 恢复模式（2026-12-08）

## 结论

新增默认关闭的 `cpfs server meta --authority-control-only`。它只打开指定
Authority 目录、启动 HashiCorp Raft、提供 authenticated `/v1/control`、
`/replicaz` 与 `/healthz`，不打开 native metadata、placement store、Files、
writer lease 或任何 serving 路径。

硬门禁：启动时 Authority 必须已有 durable migration fence 和精确 held
operation token；`MigrationOperationForFence` 失败即退出。没有 fence、token
已 End、配置不是 HashiCorp consensus、或同时启用 eventual replica 模式都会
fail closed。

这不是 serving 旁路：handler 只放行 `authority.raft` 和
`authority.migration.*`，所有文件/命名空间/registration 方法在进入
`authority.Check` 前就返回 `CodeUnavailable`。`files` 回调固定为 nil，因此
End 只能走此前已验证的“registry 无 operation、未发布 Files、Authority
inactive”的 exact durable fallback；admin 认证、cluster ID 与 Raft mTLS 配置
沿用现有 `cluster.Config`。

## 使用方式

```bash
cpfs server meta \
  --authority-control-only \
  --authority-directory /path/to/authority \
  --listen 127.0.0.1:7410 \
  --config /path/to/meta.json
```

进程只在 `/v1/control`、`/replicaz`、`/healthz` 上服务。`/healthz` 在 Raft
未就绪或仍有 pending tail 时返回 503；`/replicaz` 返回原始 `authority.Status`。

## 验证

新增 `TestMetaAuthorityControlOnlyServesExactFencedEnd`：

1. 真实单节点 HashiCorp Authority、mTLS transport、durable fence +
   `FenceAndBeginMigrationOperationWithEvidence`，然后关闭进程；
2. 通过 control-only 入口重新打开同一 Authority 目录；
3. 等待唯一 ready leader；
4. 直接发送 `namespace.get`，必须被 `control-only` 拒绝；
5. authenticated `Status` 必须返回原 fence/operation，`Active=false`；
6. authenticated exact-token `End` 成功释放 operation；
7. `owner-drain Begin` 在无 Files/generation 时返回同一 durable hold，异 token
   被拒绝；
8. 再次以 control-only 启动同一个已 End 的 fence，必须拒绝。

结果：

```text
TestMetaAuthorityControlOnlyServesExactFencedEnd PASS 2.94s
focused -race PASS 4.31s
```

本轮同时通过 `go test ./...`、`go vet ./...` 与纯 Go trimpath 构建。

## 覆盖范围与边界

已覆盖：

- 真实 HashiCorp Authority 进程、真实 mTLS Raft transport；
- durable fence + held token 的启动门禁；
- 拒绝 serving RPC；
- authenticated exact-token End；
- End 后 token 为空时拒绝再次进入控制面模式。

未覆盖，不得外推：

- ~~三节点控制面从 stopped target 的同一/复制根启动~~（已由
  [`meta-authority-control-three-process-20261208.md`](meta-authority-control-three-process-20261208.md)
  的三真实进程测试覆盖；仍限同一宿主）；
- 真实 target-stop RPC → stopped marker → target-proof；
- ~~target inventory 未被控制面启动改写的运维序列~~（复制根顺序已验证；
  产品化复制命令 `started-rollback-control` 已落地，尚未联合演练）；
- quarantine → End → `closed` 的完整产品 CLI 链；
- 跨物理机、物理掉电、正式性能。

下一步需要把该模式接入真实三 Meta 的 started-rollback 生命周期。控制面若直接
打开 target Authority 根，会改变其 `hashicorp` Raft 状态，从而影响
target-proof 的 inventory digest。真实演练必须明确选择“从离线复制根启动控制
面、原根保持静止用于 inventory/quarantine”，或先完成等价的设计修正；不能
用跳过 digest 的方式凑 PASS。


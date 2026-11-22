# Data PUT inventory 提交候选

> 状态：实现与真实 Local/bbolt 单元回归完成；未启动三 Meta/RF3 Data，也未运行
> benchmark、FUSE 或 RAID。本文是正确性和提交次数候选记录，不是吞吐优化前后证据，
> 更不是性能资格。

## 当前路径

一次需要维护 catalog 的普通新对象 PUT 依次执行：

1. 收齐 body，校验长度和 XXH3；
2. 持久 descriptor intent；
3. 第一次 `recordInventory(..., renew=true)`，bbolt `Update` 提交并保存
   `DurableAt`、`ProtectedUntil`；
4. 发布不可变 payload；
5. 原实现无条件再次 `recordInventory(..., renew=true)`；
6. 生成并返回 durable receipt。

两次 inventory 事务对相同 descriptor 写入，第二次保留已有 `DurableAt`，只前移
`ProtectedUntil`。默认 `ProtectionTTL=10m`、`RequestTimeout=2m`；descriptor intent
在 body 收齐后才记录，因此默认配置有足够余量，不应用第二次同步提交提供安全性。

## 候选变更

`recordInventory` 现在返回本次持久租约的精确 `ProtectedUntil`。payload 成功后仅在下面
条件成立时执行第二次同步提交：

```text
remaining < min(ProtectionTTL, RequestTimeout)
```

即 receipt 返回前必须至少保留：

- 配置 TTL 小于/等于 request timeout 时的完整 `ProtectionTTL`；或
- TTL 更大时的 `RequestTimeout`。

默认 10m/2m 且发布没有耗尽 8m 余量时，保留首条提交并跳过第二次同步提交。短 TTL、
慢发布或已消耗保护窗口时仍执行原第二次提交。descriptor-first 顺序、对象锁、
`DurableAt` 保留、GC mark、delete 条件、取消和 receipt 签名都没有改变。

## bbolt 写入提交数

表中只计算一次 PUT 引起的 `recordInventory` bbolt writable transaction commit，
不含启动建库、维护 inventory 分页、GC delete 或其他请求：

| 场景 | commit |
| --- | ---: |
| 默认新对象成功 PUT | 1 |
| 默认已存在对象幂等 PUT | 1 |
| 短 TTL 或慢发布触发保护续约 | 2 |
| body 取消/失败，descriptor 未持久 | 0 |
| descriptor 已持久，payload 发布失败或取消 | 1 |
| 无 `MaintenancePath` | 0 |

测试通过 bbolt 当前 meta transaction ID 的差值计数，事务 ID 只会在成功的 writable
commit 后前进；不是 mock helper 计数。

## 真实 Local/bbolt 回归

`put_inventory_test.go` 使用临时 Local backing 和真实 bbolt inventory：

- 默认新对象与已存在对象各只产生一次 inventory commit；descriptor、payload、
  `DurableAt` 和已有对象保护续期保持正确。
- 关闭并重开同一 Local 目录和 bbolt 文件后，启动 descriptor 扫描不改变已有
  `DurableAt`/`ProtectedUntil`；对象仍可读。
- `ProtectionTTL=500ms` 时第二次保护提交发生；未过期 GC 返回 protected，过期后
  payload、descriptor 和 catalog entry 一起删除。
- 发布失败保留 descriptor 与 inventory intent，commit=1；重启不续租，过期前 GC
  拒绝删除，过期后能精确清理 descriptor-only 残留。
- payload 发布阻塞时取消请求，commit=1，已持久 intent 仍受保护，staging 清理。
- body 慢传未完成即取消，commit=0，不写 descriptor/inventory，staging 清理。
- 默认 TTL 大于 request timeout 时额外覆盖慢发布：发布消耗保护窗口后回到第二次
  提交，避免 receipt 逃逸时只剩不足的安全窗口。

## 崩溃与 GC 检查

- descriptor 后、inventory 前崩溃：重启扫描 descriptor，以持久 modtime 注册 intent。
- inventory 后、payload 前崩溃：descriptor-only intent 保留；重启不延长租约，保护
  到期后可精确 GC。
- payload 后、receipt 前崩溃：未返回成功，残留仍由 descriptor-first intent 保护；
  已成功进入本地后端的副本可按同一 descriptor 重试。
- 已存在对象：第一次 inventory 续保护；对象锁使 GC 不能在 PUT 活跃期间删除。
- 取消/短 TTL：第二次提交失败仍令 PUT 非成功；已发布但未 receipt 的对象不会冒充
  已确认提交。
- 条件跳过第二次提交只适用于首条租约仍有至少 `min(TTL, RequestTimeout)` 的设置；
  否则保留原行为。没有为了吞吐缩短 descriptor intent、payload 或 GC 安全边界。

## 验证

```bash
GOWORK=off CGO_ENABLED=0 go test ./fs/cluster/data -count=1
GOWORK=off CGO_ENABLED=1 go test -race ./fs/cluster/data -count=1
GOWORK=off CGO_ENABLED=0 go test ./fs/cluster/placement ./fs/cluster/backup -count=1
GOWORK=off CGO_ENABLED=0 go vet ./fs/cluster/data
```

本证据不包含真实请求延迟、fsync 耗时、吞吐前后对比、真实进程 SIGKILL 或三节点集群。
短 TTL 和慢发布由真实 HTTP、Local backend 与 bbolt 驱动，但发布失败通过可控后端包装
注入；它不改变 Local 的实际持久化路径之外的产品安全结论。后续性能结论仍需在无
cap1m 重载的窗口用同一数据、同一二进制/commit 基线和独立验收验证。

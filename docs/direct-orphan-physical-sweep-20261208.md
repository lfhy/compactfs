# direct/session 物理孤儿副本回收实测（2026-12-08）

范围：`fs/cluster/placement.Store.GC` 的 Data inventory + conditional delete 扫尾，
不是新协议。测试装配新增可注入的 `clusterdata.ServerConfig` 钩子；生产代码未改。

## 背景

`Store.GC` 早已包含两阶段：先以 CAS 删除无根引用的 placement index，再对每个健康
成员调用 `Client.InventoryAt`，只删除 `DurableAt < now-Grace` 且
`ProtectedUntil` 已过期的对象，并复用同一个 mark epoch 做条件删除。此前唯一证据把
三个 Data 成员显式标为 unavailable，只验证 index prune；物理副本、descriptor 与
“live 对象不误删”没有真实用例。

## 本次测试

`TestDirectOrphanObjectsDeletedOnAllMembersByRealGC`：

1. 真实 `CreateData` + 4 KiB direct 写入并 `Sync(backend)`，得到唯一 live placement。
2. `direct.begin` → RF3 上传 → `direct.publish`，不提交 namespace mapping。
3. 丢弃写计划 lease；placement `PrepareTTL=50ms`。
4. 三个真实 `clusterdata.Server` 开启 `MaintenancePath`、`ProtectionTTL=50ms`、
   `MinGCAge=10ms`，等待两个保护窗口过期。
5. 真实 `Store.GC`（`Grace=300ms`）：
   - `RemovedPlacements=1`
   - `Deleted=3`，`Bytes=3×4096`
6. 逐成员断言：孤儿 object key 与 `clusterdata/v1/descriptors/<id>.json` 均为
   `backend.ErrNotFound`；live 对象仍在。
7. 重开 peer 读回 baseline，内容与长度不变。

结果为 PASS 0.43s；`-count=3` PASS 2.56s；focused `-race` PASS 1.55s。

## 装配改动

- `newDirectFixtureWithData` 增加可选的 `configureData func(*clusterdata.ServerConfig)`；
  已有调用传 `nil`，控制面与数据面行为不变。
- 维护类 fixture 的数据客户端新增真实响应签名校验
  （`clusterdata.VerifyResponse`）；普通 fixture 保持原样，避免无关测试改语义。

## 边界

- 单进程 fixture，memory Data 后端；证明的是“GC 经真实认证 inventory/delete 在三个
  成员上删除”，不是磁盘掉电、torn write 或 24 小时生产保留期演练。
- TTL 被压到毫秒级，仅用于测试窗口；生产默认不变。
- 未组合崩溃/换主后重启；未跨物理机。二者仍 OPEN。


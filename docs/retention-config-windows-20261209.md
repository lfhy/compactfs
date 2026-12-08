# 有界保留窗口的显式配置（2026-12-09）

## 目的

为真实三进程 direct/session 组合测试提供显式、可审计的短 retention/TTL 注入，
同时保持生产默认值不变。此前测试只能在单进程 fixture 中直接把 library 配置设成
50ms；产品 `server meta` / `server data` 进程没有对应入口，无法把
“Raft 换主 × publish-before-commit 崩溃 × 短 TTL × 真实 GC”放在同一条时间线里。

## 新增配置

| 命令 | CLI / TOML | 默认 | 作用 |
|---|---|---|---|
| `server meta` | `--maintenance-gc-grace` / `meta.maintenance.gc_grace` | `0` → 24h | `Store.GC` 最小对象年龄；客户端 `server maintain gc --grace` 只能加长 |
| `server meta` | `--placement-prepare-ttl` / `meta.placement.prepare_ttl` | `0` → 10m | 未发布 placement 保护期 |
| `server data` | `--protection-ttl` / `data.protection_ttl` | `0` → 10m | 新对象 Data 防删保护期 |
| `server data` | `--min-gc-age` / `data.min_gc_age` | `0` → 10m | Inventory/Delete marker 最小年龄 |

有效值必须为 `0` 或 `1ms..24h`。`0` 不是“立即过期”，而是明确沿用库内生产默认。
显式非零值会真实改变该进程的 retention 行为，因此只用于隔离测试或有明确运维方案
的恢复窗口；默认部署不会缩短任何保留期。

## 安全边界

- 没有关闭 Sync、RF3、Lease/Fencing、CAS、namespace/placement 原子提交或 GC 的
  publication freeze。
- 没有 TTL 冒充分布式一致性；短 TTL 只改变真实 GC/保护窗口，换主 fencing 仍由
  Authority generation、writerlease fence 和旧 session/handle 拒绝完成。
- 显式短值不会自动传播到其他节点；测试必须给每个参与成员一致配置，并记录该
  配置属于测试环境而非生产 24h retention 资格。
- 配置解析测试覆盖 TOML、CLI override、负值、低于 1ms 和超过 24h 的拒绝。

## 验证

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run 'Test(DataRequestDeadlineAndPlacementPolicyConfig|MetaMaintenanceConfigAndOverride)$' -count=1
ok github.com/lfhy/compactfs/cmd/server 0.017s
```


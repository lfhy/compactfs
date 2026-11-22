# Prepared Immutable Upload 重签真实回归

本测试在[实际验证环境](multiwriter-environment.md)上启动三个独立 Meta、两个 Gateway、独立 Auth、三个 RF3 Data 和一个替补 Data。测试文件、控制目录和所有服务均由本次 runner 在 `/data1` 新目录创建；writer 是独立 Go 进程，通过真实 HMAC WebSocket 控制面、Gateway 路由和 Data HTTP 传输运行，不使用测试线程或 mock。

## 可复现命令

```sh
WORK=$(mktemp -d /data1/cpfs-renewed-XXXXXX)
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/compactfs" .
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-weighted-cluster.py \
  --local-only --binary "$WORK/compactfs" --work-root "$WORK" \
  --mib 1 --report "$WORK/report.json"
```

runner 编译并启动新的 `scripts/verify-renewed-writer.go`。该 helper 不经过普通 `WriteAt`：

1. 对已存在的 1 MiB 文件执行 `direct.begin(offset=0, size=1MiB, grant_format=2)`，取得持久 lease。
2. 用本次唯一的 1 MiB 正文执行 `direct.lookup`，要求 `Existing=false`，再执行 `direct.prepare`。
3. 写入 `prepared.json` 并等待 `continue-prepared`。runner 此时通过 admin `writerlease.list` 核对同一个 lease ID、范围和 fence，确认 epoch=6。
4. 调用 `direct.renew_object`。helper 核对 ObjectID、canonical Ref、三个节点/incarnation/UploadID/AttemptID 完全不变，fence 不变，epoch 严格增加，并写 `renewed.json`。
5. runner 再次通过加权 Meta 的 admin RPC 观察同一个 lease ID，要求 epoch 已持久变为 7、fence 仍为 1，然后允许上传。
6. 只用续签后的三个 bearer 写票，经真实 Data HTTP 路径完成三次 PUT，取得三份带 node/incarnation/durable time 的 receipt，并执行 `direct.publish`。
7. publish 后、`direct.commit` 前等待 `continue-commit`。runner 此时用普通 SDK 读回整个文件，确认 inode mapping 仍是旧的 1 MiB 正文；publish 只发布不可变对象，不发布文件映射。
8. 放行 commit 后，`direct.commit` 在 Meta admission 中验证当前 lease，一次 CAS 替换第一个窗口；普通 SDK 再读回新正文。helper 也用新的 SDK 会话做完整 1 MiB 读回校验。

控制文件只协调进程阶段，不携带 secret。helper 只记录 token 的 SHA-256 指纹，不输出 AccessKey、SecretAccessKey、SecurityToken 或原始带身份日志。

## 实际结果

本次工作目录：

```text
/data1/cpfs-renewed-UfI09I
writer root /data1/cpfs-renewed-UfI09I/cpfs-weighted-local-e1446xyq
```

报告 `/data1/cpfs-renewed-UfI09I/report.json` 为 `success=true`，包含 11 项检查。关键值：

```text
initial leader       meta-2
file / inode         renewed-window.bin / 3
initial lease epoch  6, fence=1
renewed lease epoch  7, fence=1
same lease ID        yes
RF3 nodes            data-2, data-3, data-1
same upload/attempt  yes
fresh token SHA256   yes, all three changed
durable receipts     3
payload hash         a666bbe45d1b135e7198712fe037ef95
published volume ID  bffe147dd3e313119a37de33ac4bcbdc
read-back hash       a666bbe45d1b135e7198712fe037ef95
```

`prepared.json` 与 `renewed.json` 的 upload/attempt 数组逐项相同，token 指纹数组不同；三个 receipt 的 `durable_at` 均非零。publish 后的 SDK 读回仍等于旧正文，commit 后读回完整等于新正文。测试继续执行了 admin 精确撤销、跨多数分区、旧 leader 隔离、全组无多数、Meta 强杀与空盘重建、authority-only 丢失和 RF3 替补修复；最终所有原文件与本次新窗口都保持可读。

产品二进制：

```text
SHA256  06cc25461d0deb8a4eb6d0ccce9a3f3d8a2a37d3a48a7a9424a6d8cc34258c3a
BLAKE2b 05ac117fb8481e38acb3c3d29325ea40448aa28a19fa3b73671049224c75c1fa63d3eb4befcd77e7e99caca7b00c3c192fcec03860a55c1536db851212ee26f3
```

报告完成时间 `2026-11-22T06:11:48Z`。

## 边界

- 本次 runner 执行的是 Data proxy 路由；helper 支持 `direct`，但没有在本次报告中声称已执行 direct 路由。
- 本测试证明“已 prepare、尚未发 PUT”的对象能通过新 epoch 重签，并用新 STS 完成 RF3/publish/commit。它不撤销已经发出的 bearer PUT。
- 没有独立 lease heartbeat；上传持续超过 TTL 时仍需其他续租点。`writeLeaf` 的 Data PUT 鉴权过期自动重试已在本报告之后实现：仅对 403+`unauthenticated` 或本地完整票据过期，每个副本最多一次，同一对象三路共享一次 `direct.renew_object`；没有在该三进程报告中注入过期，验证见 `docs/multiwriter-lease-validation.md` 的自动重签小节。
- 已准入的慢 PUT 在撤销后仍可能完成并留下不可变 orphan；最终 inode 安全由 commit admission 保证。跨 leader 物理 orphan GC 仍未完成。
- 本测试是单机多进程、真实 TCP、真实持久目录，不等于跨物理机吞吐或断电持久性测试。

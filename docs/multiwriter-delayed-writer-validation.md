# 暂停 Writer、管理撤销与选主 Fence 验证

本测试在[实际验证环境](multiwriter-environment.md)上启动三个独立 Meta、两个 Gateway、独立 Auth、三个 RF3 Data 和一个替补 Data。每个服务使用自己的目录、端口和进程；Raft 对等连接穿过本次 runner 创建的 TCP 中继，客户端仍经真实 Gateway 和 HTTP/WebSocket 协议。writer 是独立 Go 进程，不是测试线程或 mock。

## 可复现命令

```sh
WORK=$(mktemp -d /data1/cpfs-delayed-writer-XXXXXX)
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/compactfs" .
python3 -B scripts/verify-weighted-cluster.py --local-only \
  --binary "$WORK/compactfs" --work-root "$WORK" --mib 1 \
  --report "$WORK/report.json"
```

runner 同时编译 `scripts/verify-delayed-writer.go` 和 `scripts/verify-writerlease-admin.go`。前者在首个真实 `/v1/data/` PUT 发出前写入 marker，并等待 resume 文件；runner 随后发送 `SIGSTOP`。因此暂停时 `direct.begin`、durable `writerlease.Acquire`、`direct.lookup` 和 `direct.prepare` 已完成，写 STS 与 Data reservation 已存在。暂停点不是已发送的 commit frame；它验证的是旧 writer 恢复后继续 PUT/publish/commit 的迟到提交边界。

## 场景一：精确撤销后的迟到提交

在同一 inode 的 2 MiB 文件上保留两个固定窗口。writer A 尝试替换第二个 1 MiB 窗口，在首个 Data PUT 前暂停。admin HMAC RPC 的 `writerlease.list` 找到唯一匹配的 namespace/inode/range/writer lease：

```text
lease epoch=8 fence=1
```

随后通过 `writerlease.revoke` 提交完整 `{id, epoch, fence}`，返回 `revoked=1`、writerlease event `epoch=9`。恢复 writer A 后：

- 已签发的 Data PUT/publish 仍可能完成，这是不可变对象的推测性写入；
- `direct.commit` 在共享 Authority admission 中拒绝旧 token；
- 客户端得到 `stale file handle` 和 `writer lease is absent, revoked or expired`，而不是 EIO；
- 完整 2 MiB 读回仍与初始内容逐字节一致，旧窗口 mapping 没有发布。

这说明撤销与 commit 在同一个 Authority gate 线性化，且 direct 协议保留 stale 分类。

## 场景二：暂停跨选主与 FenceAll

writer B 在第二个文件的第二个 1 MiB 窗口前暂停，持有一个 lease；记录的 generation 为 `fence=1`。runner 断开旧 leader 与另外两个 voter 的双向 Raft 连接，仍保留所有进程。多数派选出新 leader；只有在新 Meta 完成 `FenceAll` 并开放 namespace/file 服务后，admin `list` 才返回：

```text
fence=2
leases=<empty>
```

旧 lease ID 已从新 leader 的持久 writerlease 状态消失。新 writer 用全新会话提交同一 inode 的第一个窗口。恢复 writer B 后，其原控制连接仍指向被隔离的旧 leader；该进程最终以 `metadata authority is not the active leader` 失败，没有发布第二窗口。旧 leader 的 Data 对象可能留下不可变 orphan，但不能改变 inode mapping。

分区恢复、无多数拒绝、Meta SIGKILL/重开、仅 Authority 目录丢失恢复、Data SIGKILL 与 RF3 替补完成后，runner 再次读回：

- 新 writer 的第一窗口保持完整；
- 第二窗口仍是测试初始内容，不是暂停 writer 的替换值；
- 被精确撤销的独立文件仍保持原内容。

## 实际结果

成功报告为 `/data1/cpfs-delayed-writer-yKFEdv/report.json`，工作目录 `/data1/cpfs-weighted-local-h5x_dl7l`。报告 `success=true`，包含 10 项检查。产品二进制：

```text
SHA256  472777de9ce40d608513ef61963af817ffbc587e4d3d7daa9b66d6adff3a9066
blake2b ab0e24998ee675c69e9d817cd6ecc1d681e961d52ebc0943d450291e38dac30028c229e303398f7436ec8037671abb6b0a8b0c5f91ad314e2ff68afcd3852ccf
```

场景一 lease 为 `epoch=8, fence=1`，撤销事件为 `epoch=9`，commit 明确返回 stale。场景二旧 lease 为 `epoch=14, fence=1`，新 leader 为 `fence=2` 且无活动 lease；旧 writer 的失败结果为 `metadata authority is not the active leader / context deadline exceeded`。这里不把该 error 冒充 ESTALE；ESTALE 的证明来自场景一的精确撤销。最终重跑前一次在远程 Meta 空盘恢复后遇到 Gateway 路由仍指向非 active Meta；runner 现于该恢复点也等待 discovery 的 active leader/term 收敛，最终成功报告保留。

admin exact revoke 收紧为必须携带完整 `{id, epoch, fence}` 后，runner 已用同一个真实三进程流程重跑：

```text
报告      /data1/cpfs-exact-fence-Ujjj8i/report.json
success   true
checks    10
revoke    revoked=1 epoch=9 fence=1
writer    stale: writer lease is absent, revoked or expired
SHA256    ab4982ed1458f6b595587ff9a516ac5886a3974ee6a5e32a02b4e4907a7c0988
```

旧的 `yKFEdv` 报告保留为收紧前的独立证据，不用它冒充完整三元组验证。

## 边界

- 这是单台主机上的多进程、真实 TCP 和真实持久目录测试，不代表跨物理机吞吐或断电持久性。
- 屏障在首个 Data PUT 前。已验证暂停上传后恢复的 publish/commit 边界，没有构造 WebSocket commit 帧已在网络中延迟的确定性网络注入。
- Data STS 仍是 bearer token。撤销/FenceAll 后，已经准入的 PUT 可以完成并生成不可变 orphan；当前没有跨 leader 物理 GC 的证明。
- 未覆盖上传中途 heartbeat；已 prepare 写票重签已由独立的[重签真实回归](multiwriter-renew-object-validation.md)覆盖，不能再用本测试替代该能力。

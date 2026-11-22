# 两物理主机 Multi-Writer 验收模式

日期：2026-11-23。适用提交：本文件所在提交。当前状态：**实现与静态单测已完成，真实两机验收尚未执行**；运行中的 cap1m 不得被本次或本文件改写为通过证据。

## 入口与边界

`scripts/verify-weighted-cluster.py --crosshost-multiwriter --yes` 在原有双机拓扑上增加真实 writer 阶段。默认路径和 `--local-only` 路径保持原行为；新阶段只在非 loopback、显式 `--yes` 时启动，并在开始前执行下列门禁：

1. source worktree 必须无未提交或未跟踪文件；
2. 本机与远端 `ps` 均不得有另一个 `benchmark-multiwriter.py --profile cap1m` 进程；
3. 必须显式给出尚不存在的 `--report` 路径，避免覆盖历史原始证据；
4. 产品 ELF 的 `go version -m` 必须自报当前 `vcs.revision` 且 `vcs.modified=false`；
5. 两 host 的 boot ID 必须不同，防止 SSH alias/容器入口把同机伪装成两物理主机。

新阶段仍创建本机 `/data1` 与远端 `/root/cpfs-weighted-crosshost-*` 隔离目录。SSH 只负责部署、文件屏障、生命周期和 `/proc` 身份核验；产品 RPC、Gateway 和 Data bytes 走本次产品端口。两个 SDK writer 分别是本机和 `root@192.168.41.100` 上的独立 Go 进程，不使用 goroutine 或 mock 代替。

拓扑：本机 Gateway + Meta-1/Meta-2 + Data-1/Data-2 + Auth，远端 Gateway + Meta-3 + Data-3；RF3 由两台物理主机的 Data 组成。writer 只使用 `proxy` 路由。该模式不证明跨机 `direct` Data 入口、物理网络分区注入或吞吐。

## 覆盖项

| 验收动作 | 实现路径 | 机器可读证据 |
| --- | --- | --- |
| 两主机两个独立 SDK writer 对同一 inode 的 0..1 MiB、1..2 MiB 窗口写 | `verify-delayed-writer.go`；两侧分别等待首个真实 `/v1/data/` PUT | `crosshost_multiwriter.two_host_windows` 含两侧 plan/result/lease、inode、fence、完整读回 |
| 原子 append | `verify-append-client.go -adapter native`，两个独立进程各写 4 条 4 KiB 记录；结果 JSON 由 helper 写各自 host 的结果文件 | `two_host_append.receipts` 校验 16 个不重叠 offset，完整文件 32 KiB 读回 |
| 上传前暂停与精确 revoke | 远端 writer 在首个 Data PUT 前 `SIGSTOP`；admin 使用精确 `{id,epoch,fence}` | `exact_revoke` 保存 lease、revoke 结果、`ESTALE` 结果和旧正文读回 |
| Meta leader `SIGKILL` 后自动 `FenceAll` | 本机 writer 暂停在 Data PUT 前，强杀当前 leader；等待 replacement leader 持久移除旧 lease 且 fence 前进 | `leader_fence` 保存 killed/replacement leader、fence before/after、旧 writer 结果、新 writer 读写 |
| 恢复后读回 | 原 Meta 重启、authority-only 丢失恢复、RF3 坏 Data 替换后再次全量读回 | `crosshost_multiwriter.recovery` 与最终 `checks` |

暂停点位于首个真实 Data PUT 之前，不是 commit frame 已发送之后；允许 speculative immutable PUT/publish 完成，但 mapping 不得变化。runner 以 inode+精确 offset/bytes 定位 lease，再由其唯一 `{id,epoch,fence}` 执行 revoke，不把多个 writer 共用的 `writer_id=client` 当作身份。旧 writer 的 `outcome != success` 不是唯一证据，报告同时保存旧正文完整读回和新 leader lease/fence 状态。

## 报告字段

`report.json` 的顶层和 `crosshost_multiwriter` 至少包含：

- `source.revision`、`source.worktree_clean/status`；
- 产品 `go version -m`、revision/modified 绑定、`binary_sha256`、runner SHA-256；
- 每个 helper 的本地/远端 SHA-256 与路径，以及 client credentials 的本地/远端一致 SHA-256（不输出密钥）；
- 两个 host 的 hostname、node、kernel、machine、boot ID；
- 本次产品/helper 的 host、PID、`starttime`、PGID、UID 和 `/proc/<pid>/exe` 归属；
- 每个检查的原始 lease/fence/result/readback；
- 所有启动命令（mesh key 已替换为 `<mesh-key>`）；
- Gateway 已建立的 TCP 连接归属；
- `cleanup.status`、自有进程总数、残留 PID 身份、远端证据目录路径。

`crosshost_multiwriter.status=passed` 只表示该阶段完成；完整运行还必须 `report.success=true`。异常会写 `crosshost_multiwriter.status=failed`、`failures` 和顶层 `error`，finally 仍停止本次自有进程并写出报告。若 SSH supervisor 先退出但远端 child 仍存活，cleanup 会按已采集 PID/starttime/executable 先 `SIGCONT`，再 TERM/KILL；最终必须无同 PID/starttime 残留，且 `cleanup.status=clean`。

## cap1m 结束后的执行命令

先确认 cap1m 与所有块层/回环故障已结束，且目标提交工作树干净：

```sh
cd /root/compactfs
set -o pipefail
git status --porcelain=v1
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
EVID=$(mktemp -d /data1/cpfs-crosshost-mw-evidence-XXXXXXXX)
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-weighted-cluster.py \
  --binary "$PWD/bin/compactfs" \
  --work-root /data1 \
  --remote-host root@192.168.41.100 \
  --local-address 192.168.68.254 \
  --crosshost-multiwriter --yes --mib 2 \
  --report "$EVID/report.json" 2>&1 | tee "$EVID/run.log"
sha256sum "$EVID/report.json" > "$EVID/report.json.sha256"
```

脚本自身会拒绝正在进行中的 cap1m。`EVID` 与 runner 创建的 `root` 可以不同；以报告中的 `root` 和 `remote_root` 为准保留双方日志与状态目录。

## 通过复核

在相同证据机上执行：

```sh
python3 - "$EVID/report.json" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
r = json.loads(p.read_text())
mw = r.get("crosshost_multiwriter", {})
assert r.get("success") is True
assert r.get("source", {}).get("worktree_clean") is True
assert mw.get("executed") is True and mw.get("status") == "passed"
assert {v["host"] for v in r["owned_processes"]} == {"local", "remote"}
assert mw["two_host_windows"]["local_plan"]["inode"] == mw["two_host_windows"]["remote_plan"]["inode"]
assert mw["two_host_append"]["bytes"] == 32768
assert mw["exact_revoke"]["result"]["outcome"] == "stale"
assert mw["leader_fence"]["fenced_state"]["fence"] > mw["leader_fence"]["fence_before"]
assert r["cleanup"]["status"] == "clean"
assert not r["cleanup"]["residual_owned_processes"]
print("cross-host Multi-Writer report verified")
PY
```

保留 `report.json`、`report.json.sha256`、`run.log` 和报告指出的本地/远端 `root` 日志。真实执行前不得把本页写成“跨物理主机验收通过”；本页只证明入口、门禁和机器可读字段已实现。

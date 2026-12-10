# Five-member migrated started-rollback process lifecycle

日期：2026-12-10

源码基线：`35ef02f1`（本步只改 `cmd/server` Linux 进程测试，生产 Go 源码未变）

产品二进制：`/root/compactfs/bin/compactfs`
SHA-256：`7c6795467390ee3c05e1c329e09cb496522eb425691abb0ff97fd545e62de5ac`

## 结论

真实同宿主 loopback 产品进程现在可以完成五成员 started-rollback：

1. 从真实迁移出的三成员 HashiCorp Authority 目标启动；
2. 通过两次认证 `authority.membership.add` 依次加入 `meta-4`、`meta-5`；
3. 两个空根新 voter 都收到 authoritative InstallSnapshot，并由各自产品 supervisor 重启安装三个 native domain；
4. 干净冷重启全部五个 Meta，再写入/读回 warm 与 cold 文件；
5. 从“不可变三成员 target + revision-1 五成员 live plan”派生 v2 effective target；
6. 执行真实 fence/prepare/begin、operator snapshot、两次 coordinator SIGKILL、五个 target stop/proof；
7. 复制五份完整 stopped Authority root，启动五个 control-only 进程并选出 control leader；
8. 完成 quarantine、exact End、`closed`；
9. 停掉 control-only，从完整五成员 control roots 重启 full Meta，精确清 fence；
10. 读回 pre-cut 数据、写入并读回新文件，确认 ended operation token 不存在；
11. 原 weighted source Authority 保持逐字节不变且仍 fenced。

这不是跨机、物理掉电、24h retention 或正式性能证据。

## 产品事实

- `hashicorp-target.json` 与 conversion receipt 仍为三成员，未被原地改写。
- v2 started-rollback effective target 与 live membership plan 都覆盖
  `meta-1..meta-5`，并绑定 plan revision/digest、source target digest 与逐成员证书 pin。
- `meta-4`、`meta-5` 均由真实 AddVoter 加入；二者产品日志都出现
  `compactfs Meta runtime snapshot restart attempt=`。
- 冷重启后的 committed membership 为五成员，五个 native namespace/placement
  applied sequence 与 leader 一致，且共享同一 placement backend identity。
- 五个 static/plan-added 成员都走真实 started-rollback target stop RPC；两次
  coordinator SIGKILL 后的恢复、completion、post-stop inventory 与 target proof
  不是测试侧伪造。
- 五个 whole-root control copy 与五个 control-only voter 达到有效 election；
  quarantine 后 root bytes 与复制前摘要一致。
- post-`closed` full Meta 重启后，pre-cut 读回、新写与 ended-token-absent 都通过。

## 实跑结果

### 五成员 normal

```bash
COMPACTFS_META_MIGRATED_FIVE_MEMBER_STARTED_ROLLBACK=1 \
COMPACTFS_META_FIRST_START_SERVING_ROOT=<disk4-isolation-root> \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaMigratedHashiCorpFiveMemberStartedRollbackProcesses$' \
  -count=1 -v -timeout 20m
```

PASS：`10.88s`。

证据根：

```text
/srv/compactfs-xfs/disk4/mw-five-startedrb-20261210.aBqecT8w/
  meta-first-start-serving-2557432157/
```

关键值：

- plan digest：`75293dd93c55ee43dcf49c00cccedbcb3407abdc3c622be3dc449afd8ff12035`
- five-member started-rollback plan SHA-256：
  `61fc70ac09bff6a11ccd331009ff768c84f6038244f0aacf4f8e664391bcd4cb`
- cold leader：`meta-5`，term 3，cut 27
- fence/begin：cut 47，term 4
- control-only leader：`meta-3`，term 5
- post-closed full Meta leader：`meta-5`，term 6，cut 51
- `added_snapshot_restart_observed`：`meta-4=true, meta-5=true`

### 五成员 `-count=2`

PASS：`11.36s`、`12.28s`，package `23.665s`。

证据根：

```text
/srv/compactfs-xfs/disk4/mw-five-startedrb-count2-20261210.T9G7fVY1/
  meta-first-start-serving-1984870387/
  meta-first-start-serving-1203654660/
```

两轮都得到五成员 live plan、两次 AddVoter、两个 snapshot restart、五份
control root、control-only election、quarantine、`closed`、post-closed
term 6 cut 51 读回/新写。

### 五成员 race

race 产品 ELF：

```text
/tmp/compactfs-five-race
da3f59e88fa31bd59b85c48ecb6af1cbaa097469a2e22c3d2a32afbc8d2e6d63
```

```bash
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaMigratedHashiCorpFiveMemberStartedRollbackProcesses$' \
  -count=1 -v -timeout 30m
```

PASS：`58.86s`，package `59.928s`。

证据根：

```text
/srv/compactfs-xfs/disk4/mw-five-startedrb-race-20261210.n5wL81LX/
  meta-first-start-serving-988154954/
```

race 运行同样完成五 target stop/proof、五个 control-only、quarantine、
`closed`、post-closed term 6 cut 51 读回/新写与 fenced source 不变。

### 四成员回归

既有 `TestMetaMigratedHashiCorpStartedRollbackProcesses` 在同一改动上
PASS `10.86s`，证明默认单 plan-added voter 路径未回归。

证据根：

```text
/srv/compactfs-xfs/disk4/mw-four-startedrb-regress-20261210.Q9jVycMp/
  meta-first-start-serving-2570180656/
```

## 明确未覆盖

- 同宿主 loopback 子进程，不是跨物理机。
- coordinator、target、control-only 和 product ELF 的 SIGKILL 是本机进程故障，
  不是物理掉电或 torn write。
- 未执行 24h retention。
- 未执行大规模或正式性能资格。
- 未改变生产默认 engine；默认仍为 weighted。
- 未证明任意成员数无界扩展；本步只给出真实五成员生命周期，六成员仍只有离线
plan projection 单测。

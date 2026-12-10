# raftstore 闭区间删除修复（2026-12-10）

## 结论

`utils/raftstore.Store.DeleteRange` 之前按 `[min,max)` 删除，而
`github.com/hashicorp/raft v1.8.0` 的 `raft.LogStore` 契约明确要求闭区间
`[min,max]`。冲突后缀截断时会保留 `max` 这一条日志，在下一次启动形成没有
snapshot 覆盖的持久日志缺口。

本次把实现改为真正删除 `min..max`，并把仓库内单条删除统一改为
`DeleteRange(i,i)`。没有修改 bbolt bucket、日志编码、snapshot、FSM、wire、
Sync、RF3、Lease/Fencing 或卷格式。

## 真实触发

六成员 started-rollback 产品进程门禁的 `-count=3` 第二轮回炉在 meta-6 冷启动
失败：

```text
missing durable logs 398..406 beyond validated snapshot 388
```

对保留的持久 store 做只读检查：

```text
first=2 last=407 gaps=[[398 406]]
```

同轮其他成员没有缺口，排除了测试并发或全局网络问题。上游在 follower
catch-up 的冲突后缀上调用闭区间删除；旧实现留下最大索引 407，使 398..406
成为未覆盖缺口。

原证据根：

```text
/srv/compactfs-xfs/disk4/mw-six-startedrb-count3-20261210.h2ftLEWS/run/meta-first-start-serving-233103807
```

缺口文件：

```text
started-rollback-control-copies/meta-6/authority/hashicorp/raft.db
```

## 修复与回归

- `DeleteRange(min,max)` 只接受 `min>max` 为空操作；`min==max` 删除一条。
- 回归覆盖 `[2,5]` 删除、单条 `[6,6]`、前缀 `[1,7]` 保留 8，以及稀疏 key。
- bootstrap 单条清理和所有 snapshot/gap 测试夹具都改为闭区间调用。
- `cmd/auth` 的 retained-tail 负例改为删除 `[snapshot+1,last-1]`，明确保留最后一条
  日志以验证启动时的持久日志缺口预检；旧夹具误把 `last` 一并删除。

已通过：

```text
CGO_ENABLED=0 GOWORK=off go test -count=1 ./utils/raftstore ./utils/hashicorpraft ./fs/cluster/authority
ok 0.605s / 15.287s / 149.130s

CGO_ENABLED=0 GOWORK=off go test -count=1 -run 'TestAuthNativeSnapshotWeightedToHashiCorpProcesses/missing-retained-tail' -v ./cmd/auth
ok 4.317s

CGO_ENABLED=1 GOWORK=off go test -race -count=1 ./utils/raftstore ./utils/hashicorpraft
ok 1.810s / 18.213s

CGO_ENABLED=0 GOWORK=off go test -count=1 ./...
ok（全部包通过；authority 150.623s，files 141.369s）

CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

## 边界

修复后的六成员进程运行已完成 AddVoter、InstallSnapshot restart 和六进程冷重启，
但随后 operator snapshot RPC 收到 transport EOF。该运行未 PASS，不能据此宣称
六成员 started-rollback 已闭合。该独立失败继续保留并诊断；跨物理机、物理掉电、
24h 与正式性能仍是 OPEN。

# HashiCorp serving drain：独立 supervisor 进程生命周期（2026-12-09）

## 目的

此前的三进程 serving-drain 测试虽然启动真实产品 ELF，但 stop/restart 由测试进程
直接 `SIGKILL`/`exec.Command` 完成。本步增加一个独立的 test-owned supervisor helper
进程：父测试只通过 stdin/stdout JSON 协议请求 start、kill、restart、shutdown，
真实 Meta 子进程由 helper 创建、持有和终止。这样就验证了“生命周期不属于被验证
进程自身”的进程边界。

这仍不是生产 systemd/operator supervisor，也不是跨机、掉电或正式性能资格。

## 实现

新增 `cmd/server/meta_external_supervisor_process_test.go`：

- `TestMetaExternalSupervisorHelperProcess` 在
  `CPFS_META_EXTERNAL_SUPERVISOR_HELPER=1` 下运行，读取 root/temp 环境变量；
- helper 维护子进程表，支持：
  - `start`：以给定 argv 启动产品 ELF，日志写入 `<root>/<name>.log`；
  - `kill`：对子进程发送 `SIGKILL`，等待 reap；
  - `restart`：终止同名旧子进程后以同一 argv 启动；
  - `shutdown`：对所有仍持有的子进程发送 `SIGTERM` 并等待；
- 父测试用 JSON 请求/响应获得子进程 PID 与 `/proc` start-time，创建只读
  `metaRestartProcess` shadow 供现有 health/leader/apply helper 使用；实际信号
  只由 supervisor 发出；
- `TestMetaHashiCorpServingDrainExternalProcessLifecycle` 在
  `CPFS_META_HASHICORP_EXTERNAL_SUPERVISOR=1` 时改走该 supervisor；默认直接进程
  路径保持不变。

真实进程仍为三个 `--consensus-engine=hashicorp-raft` Meta，带 mTLS、per-member
peer pin，以及三个 RF3 Data；全部由当前构建的产品 ELF 启动，隔离根在 disk4。

## 生命周期

本次运行：

1. 初始 leader `meta-3`（term 2），产品 CLI `server drain begin` 通过真实
   `Files.Quiesce` 记录 drain，发布会话随后 `EBUSY`；
2. 父测试向 supervisor 发送 `kill meta-3`，supervisor 对真实 Meta 进程发
   `SIGKILL` 并 reap；`meta-1` 在 term 3 成为 active leader；
3. 父测试向 supervisor 发送 `start meta-3-restarted`，supervisor 从同一 durable
   roots 启动产品 ELF；restarted 成员复制 term-3 状态并保留 exact drain；
4. 通过 replacement 提交新 journal entry，确认 restarted 成员 applied 到
   `last=22 applied=22 term=3 leader=meta-1`；
5. supervisor kill `meta-1`；`meta-2` 在 term 4 合法当选，drained `meta-3`
   保持 503、Files 未发布；
6. 产品 CLI 对 `meta-2` 执行 exact node/id/epoch End；drained follower 的 applied
   记录被清除，undrained leader 服务新写入、baseline 与 rejoin payload；
7. shutdown 由 supervisor 发送 `SIGTERM` 并 reap；无残留 owned Meta 进程。

## 实测

```bash
COMPACTFS_META_HASHICORP_DRAIN=1 \
CPFS_META_HASHICORP_EXTERNAL_SUPERVISOR=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_DRAIN_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpServingDrainExternalProcessLifecycle$' \
  -count=3 -timeout 10m
```

- normal `-count=3` PASS 20.653s；单次详细运行 6.688s。
- focused race 首次出现一次失败：leader 已记录 drain（日志
  `Meta serving generation retired by drain`），但 CLI 在读取响应时得到
  `failed to read frame header: EOF`。随后 `-count=1` PASS 9.633s，
  `-count=3` PASS 25.308s。该记录先以 OPEN 提交为 `8ca81397`；随后
  [Files retirement ACK hold](files-retirement-ack-hold-20261209.md) 修复了
  Files generation retirement 丢弃已提交响应的真实缺陷。修复后同一
  external-supervisor 生命周期 normal `-count=3` PASS 20.206s，focused race
  `-count=3` PASS 26.271s；不以自动重试 begin 掩盖不确定结果。
- 产品二进制 SHA-256：
  `34c8dfec631f1f79f2c70ca0c9c3b6263adb98b08de30f61707eb193162268e7`。

## 边界

- supervisor helper 是测试二进制中的独立进程，不是生产编排器；生产 systemd /
  Kubernetes / 外部 operator 的 stop/restart、双人审批和真实业务 drain 仍 OPEN。
- 同宿主 loopback/mTLS，不是跨物理机；进程 SIGKILL 不是物理掉电。
- supervisor 本步只增加跨进程生命周期证据；紧随的 ACK-flush 修复改变了 Files
  retirement 的 RPC close 路径，但没有改变卷格式、RPC wire、Sync、RF3、
  Lease/Fencing、serving-drain 记录格式或确认边界。
- 动态 AddVoter/RemoveServer、>3 成员、started-rollback 四节点组合、24h retention、
  跨机和正式性能仍 OPEN。


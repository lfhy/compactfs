# Array 多 Writer 锁与真实文件回归

## 结论

`backend.Array` 的 `Put`、`PutImmutable`、`Delete` 和 `Repair` 以前只有实例内 stripe 锁。
两个独立 `Array` 实例可同时读取同一旧提交记录；`Repair` 随后无条件重写分片和提交记录，
即使 `Delete` 已成功复制 tombstone 并删除分片，也可能把对象复活。该行为不依赖具体 RAID
级别，因为所有级别共用同一逻辑对象提交记录；RAID/EC 分片本身是完整 representation，
不存在需要原地更新的共享 partial stripe 或 parity 扇区。

修复在所选组的主成员上，使用既有 `ImmutablePutter` 条件创建一个短生命周期对象锁：

```text
cpfs-array/v1/parts/<layout-sha256>/locks/<logical-key-sha256>
```

锁覆盖旧记录读取、分片上传、提交记录发布/复制、tombstone 和删除。另一个进程并发修改同一
逻辑对象时得到 `ErrArrayBusy`；同实例不同对象仍可并行。锁对象不进入逻辑 `List`，不改
superblock、阵列指纹、`CPFSAO01` 提交记录或既有卷格式。操作返回前删除锁。进程崩溃或锁
删除失败会留下 fail-closed 标记，这是有意的安全选择，不会自动猜测旧 writer 已死亡。

## 修复前真实失败

根因回归使用两个独立 `Array` 实例和真实 `Local` 目录。测试只在真实分片 `Put` 前设置调度
屏障，不模拟磁盘故障，也不替换 Local 的读写：

1. 写入一个已提交对象。
2. 启动 `Repair`，停在重写分片之前。
3. 另一个实例完成 `Delete`。
4. 放行 `Repair`；旧代码重写未删除记录并返回成功。
5. 随后 `Get` 重新读到对象。

修复前：

```text
$ CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
    -run TestArrayConcurrentRepairDeleteDoesNotResurrect -count=1 -v
--- FAIL: TestArrayConcurrentRepairDeleteDoesNotResurrect
    concurrent repair resurrected a completed delete: <nil>
```

这不是 mock 后端结果：两个成员均为 `backend.NewLocal`，分片和提交记录均通过真实文件
创建、同步、重命名和删除。

## 修复后覆盖

同一测试对 RAID0、RAID1、RAID5、RAID6、RAID10、RAID50、RAID60 和通用 EC 分别建立独立
Local 成员。修复后 `Repair` 或并发 `Delete` 在争用处返回 `ErrArrayBusy`；完成后重新执行
Delete，最终 `Get` 必须为 `ErrNotFound`。

另有一个独立子进程测试：父进程持真实对象锁，子进程打开同一 Local 阵列执行可变 `Put`，
必须得到 `ErrArrayBusy`；父进程释放后，另一个子进程必须成功。原有同进程不可变竞争测试
仍要求恰好一个成功、其余为 `ErrExists`。

PUT/Delete 共用同一锁的另一个真实 Local 回归会在 `Put` 完成分片上传、阻塞主成员提交记录
发布时启动 `Delete`。修复后 `Delete` 必须得到 `ErrArrayBusy`；放行 `Put` 后必须读回完整
replacement。测试也接受“Delete 先完成”的分支，但那时最终读取必须是 `ErrNotFound`，不能留下
主成员非删除记录引用已删除分片的悬挂状态。

```text
$ CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
ok   github.com/lfhy/compactfs/fs/backend
```

覆盖继续包括既有失败上传重试、成员替换、损坏分片重建、tombstone 清理和所有布局的
Local/Memory 既有回归。

## Owner-safe release

此后的锁 acquisition 改由可选 `ImmutableOwnerStore.AcquireOwner` 生成唯一 owner marker。
`ReleaseOwner` 必须把 acquisition 返回的 opaque lease 带到删除边界：

- Memory 在同一对象锁内核对 acquisition 代次和 token；
- Linux Local 在 marker 所在对象目录的 `flock` 内创建、完整比较 32-byte token、删除并同步目录；
- S3 从 PutObject 响应绑定 ETag，再用 `DeleteObject.IfMatch` 条件删除；
- `Prefix` 透传 lease，Afero、非 Linux Local 和缺少此能力的自定义叶使 Array 变更
  fail closed，返回 `ErrArrayUnavailable`/`ErrNotSupported`。

真实回归先取得第一个 owner，人工删除旧 marker 后由第二个 owner 接管，再执行旧 lease 的
迟到 release。它必须返回 `ErrOwnerLost`，第二 owner marker 必须仍存在；随后第二 lease
可正常删除，再次 release 返回 `ErrNotFound`。Memory、Local 和 Prefix 都执行该矩阵。
Array 层另验证 `arrayMutationLock.release` 的同一行为，并保留父进程持锁、独立子进程得到
`ErrArrayBusy` 的真实多进程回归。Linux Local 还有一个真实子进程持目录 `flock` 的测试：
父进程的 `ReleaseOwner` 在子进程解锁前必须以 context deadline 结束，解锁后才成功删除，
证明比较与删除确实位于跨进程临界区。

```text
$ CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
ok   github.com/lfhy/compactfs/fs/backend

$ CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
    -run 'TestImmutableOwner|TestArrayMutation|TestS3Owner|TestOwnerDirectoryFlock' -count=5
ok   github.com/lfhy/compactfs/fs/backend
```

S3 分支仍只连接进程内签名兼容服务，尚未连接真实云 bucket。服务端若不执行 ETag
precondition，客户端无法事后区分“条件成功”和“忽略条件后成功”，因此兼容服务必须
由部署方验证该能力。

## 边界

- 跨进程条件性依赖叶 backend 的真实条件创建与 owner-safe 删除语义。Linux Local 与 S3
  已实现；Afero 公开契约仍只保证单个适配器实例，非 Linux Local 和没有该可选能力的叶会
  让 Array 变更 fail closed。
- 旧二进制不读取该锁。升级后的多 Writer 阵列必须统一使用支持此锁和条件释放的版本；
  旧 Writer 与新 Writer 不得并发修改。
- crash、取消后释放失败或外部删除锁失败都 fail closed。当前没有 TTL、自动猜测遗留 owner
  或在线强删物理锁；恢复前必须停止所有 Writer 并由运维确认后清理对应成员上的锁对象。
- owner-safe release 只阻止旧 owner 的迟到释放误删新 marker。人工在旧 owner 仍在执行时
  删除锁并让新 owner 接管，旧 owner 已开始的其他数据或记录写入不会因此自动回滚；这不是
  在线接管协议。
- 锁无法识别升级前已经分叉的成员提交记录。`readRecord` 仍取配置顺序中的第一个有效记录，
  `Repair` 可能据此选择旧副本；这类历史状态不能靠本锁自动裁决，需要单独诊断或离线修复。
- 读取可并发；`Get` 在另一进程修改同一对象时可能返回暂时不可用，但不会把未完成 representation
  当成功数据返回。`Stat` 只做条件补齐，不做覆盖式提交。
- 仍未实现失败上传孤立分片的自动 GC、跨节点物理 GC、在线 reshape 或真实掉电/torn-write
  注入。S3 条件路径由本地签名服务测试，本次没有连接真实云 bucket。

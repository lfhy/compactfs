# RAID/EC Multi-Writer 源码审计与真实进程验证设计

基线：`766eae32769e0a531c73528afefaaf9495466e7d`。本审计只覆盖
Linux Local 目录成员、当前 Array/EC 对象协议和 `ImmutableOwnerStore` 条件锁；
不是吞吐结果，也不证明物理盘、跨机或旧 Writer 混跑安全。

## 对象与提交边界

- 一个逻辑 key 固定映射一个成员组。RAID0 只选一个成员，RAID1 选全部镜像，
  RAID10 选一个镜像对，RAID5/6/50/60/EC 在组内旋转 parity 位置。
- 每个逻辑对象是一个完整、不可变的 representation。`array_object.go` 以
  256 KiB row stripe 编码，最终 stripe 零填充；每个成员只持有该对象的 part
  文件，part key 含布局指纹、逻辑 key 摘要、representation 摘要和位置。
- 产品没有共享 partial stripe、parity 扇区或 sector 的原位更新 API。更新一个
  逻辑对象总是生成新 part key 和全新提交记录；因此不存在可被两个 Writer
  共同原地改写的共享 stripe。
- Put/PutImmutable/Delete/Repair 先在所选组主成员获取 per-object owner marker：
  `cpfs-array/v1/parts/<layout>/locks/<logical-key-hash>`。竞争者得到
  `ErrArrayBusy`，不是等待、最后写入者胜出或假成功。
- 成功写顺序是：spool/编码、向全部所选成员发布 part、条件发布主提交记录、
  复制记录到所选成员、条件释放 owner marker。成功返回后才表示 part 和记录
  复制均完成。
- 主记录已发布但记录复制未完成时没有跨成员事务。实际写可以返回错误，同时
  能读取主记录的一方已看到新正文。Repair 会重编码当前记录，统一 part 和记录
  副本；测试必须记录“返回值”与“已提交可见状态”两个边界，不能只检查返回值。
- Delete 先向全部所选成员发布 tombstone，再删除 part。tombstone 复制失败时，
  删除会返回错误但主 tombstone 可能已隐藏对象；成功的 Delete 必须在所有所选
  成员留有 tombstone，之后丢失主成员也不能回退到旧正文。

## 故障、修复与锁定

- Get 按配置顺序尝试有效提交记录；有效 fallback 记录加足够 data/parity shard
  可以降级读。写入不做 degraded mode：所选组任一成员不可用即 fail closed。
- RAID50/60 中只影响一个完整组，非受影响组仍可写；RAID10 的另一个镜像对同理。
  RAID1 的每个 key 都选全部镜像，RAID5/6/EC 在本次几何中选择全部成员，因此
  这些布局的任一成员缺失都会阻止受影响 key 的写入，直到替换并 Repair。
- Repair 只初始化所选组的空替换成员，拒绝非空外来 namespace，重新编码当前
  representation，并复制记录。它不能把已成功删除的对象复活，也不能与同 key
  Delete 并发改写。
- owner marker 没有 TTL、owner 身份或在线活性探测。SIGKILL 会留下 fail-closed
  marker；恢复服务只能在确认全部 Writer 停止后，按 inspect 得到的完整
  fingerprint 条件删除。旧二进制不读取 marker，Afero 和非 Linux Local 缺少
  条件 lease，均不在安全范围。

## 真实进程验证设计

`scripts/verify-arrays-multiwriter.py` 只使用真实产品二进制和
`scripts/array-multiwriter-evidence.go` 子进程；每个 helper 都通过公开
`backend.Array` API 打开真实 `backend.NewLocal` 目录，不存在 mock backend。

每个布局独立建立隔离根，并用 `new --config-only` 产生配置和成员身份，再由
helper 调用 `backend.NewArray` 初始化该阵列。这样直接 Array 测试不会启动
core 的后台 metadata backup，避免把额外的 `metadata/backups/*` 对象混入本次
阵列对象集合。EC FUSE 重叠场景仍由真实产品 mount 创建 metadata；其 mount 显式
关闭 metadata backup。所有数据、spool、日志、缺失成员备份和动态端口都只在
`/srv/compactfs-xfs/disk4` 的本次随机根内。

八布局 `raid0,raid1,raid5,raid6,raid10,raid50,raid60,ec` 覆盖：

1. 4 个独立进程共用一个 array 并发写不同对象；至少两个对象成员集合、长度、
   stripe、part size 和 partial-final-stripe 几何相同。
2. 同一逻辑对象、同一 partial-final-stripe 几何的 gated Put/PutImmutable/Delete
   竞争。只有持 marker 的 Writer 成功，竞争者均为 `busy`，最终唯一记录和 winner
   part 完整，busy competitor 的 part digest 不出现。
3. 主提交记录发布前暂停 Writer，移除一个非主成员后放行：写不得确认成功；记录
   主记录和恢复后的分叉现场。`21a1616` 后该现场必须使读取与 Repair fail closed，
   再由适配后的停写权威副本选择 helper 恢复；旧 runner/文档中的“Repair 统一记录”
   是历史语义，必须从当前 HEAD 重新跑出证据。
4. tombstone 发布前暂停 Delete，移除成员后放行：Delete 不得确认成功；记录主
   tombstone、fallback 和清理后的不可见状态。
5. 成功 Delete 后移除主成员：Get 必须仍为 `not_found`；恢复主成员后 Repair 也
   必须为 `not_found`，不能复活旧正文。
6. 一个成员丢失后，受影响写和主成员丢失写必须 `unavailable`；RAID0 不宣称
   降级读，其他布局按容错读取。RAID10/50/60 另测非受影响组写入后按 SHA 读回。
7. 空替换成员 Repair 期间，继续写新对象；同 key Delete 必须 `busy`。Repair 完成
   后，再丢失一个幸存成员并从重建成员恢复，最后重新写入和全文校验。
8. 每个对象按布局容错丢失 data shard 后做 SHA-256 读回；RAID5/EC 覆盖压缩去重、
   实际 winner codec、并发重复写 `busy`、丢失成员降级读和 Repair 后读回。
9. RAID5/EC 在 part 发布前 SIGKILL Writer；遗留 marker 必须阻止后续写，错误
   fingerprint 不得清理，正确 fingerprint 清理后服务恢复。
10. EC 真实 FUSE 写与独立 direct Array Writer 在操作窗口重叠；卸载、所有进程
    退出后验证、重挂并用 SHA-256 读取 FUSE 正文。

## 断言和不可宣称项

- 最终逻辑 key 集合必须与 runner 跟踪集合完全相等；每个最终记录在所有所选成员
  一致；每个 part 的数量和大小符合布局；所有可恢复对象做完整 SHA-256 读回。
- 成功后 member namespace 不能残留 owner marker 或 `.compactfs-*` 临时文件；
  故意 SIGKILL 的 spool 文件必须单独列出并保留为证据。
- `partial_stripe_in_place_shared_update=false` 是源码派生结论：产品只有完整
  immutable representation 和 per-object commit，不存在共享 partial stripe 的
  原位更新。真实运行验证的是同几何、同 key 竞争在 owner marker 处 fail closed。
- 不覆盖旧/新二进制混跑、Afero、非 Linux Local、S3 真实条件删除、无 TTL 锁定
  接管、物理盘/控制器故障、跨机 Writer、持续吞吐或全部对象类型的业务栈集成。

本轮设计已在 clean harness `38ea61f` 上用真实产品进程执行并通过；结果、原始
artifact SHA、失败边界和终态见[并发验证](multiwriter-arrays-concurrency-766eae3.md)。

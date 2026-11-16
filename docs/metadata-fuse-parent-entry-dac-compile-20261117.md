# 普通 EntryNotify 权限回归的编译检查（2026-11-17）

[普通通知父属性修正](metadata-fuse-parent-mask-entry-notify-20261117.md)的专项测试
已完成源码审查和一次隔离编译，**尚未运行**。本轮只新增外部实验测试源码，
主树产品代码、安装二进制和运行挂载未变，没有新增吞吐或权限运行结果。
源码、清单、命令、原始输出和 ELF 由[机器记录](metadata-fuse-parent-entry-dac-compile-20261117.json)绑定。

测试复用[DAC V3](metadata-fuse-parent-mask-dac-compile-20261116.md)的实际 SDK
夹具、降权 helper 和清理流程，原文件逐字不变。未来运行范围为三引擎
`bbolt/pebble/native` × `entry/suppressed` 两个独立夹具，共 6 叶、18 次子进程。
每个子进程仍须验证 UID/GID 65534、空补充组、零 capabilities，以及两个控制文件可读。

每叶先经挂载将根目录设为 0777，再由降权子进程成功创建文件，完成同 FD
Write → Sync → Close，随后 `core.SyncMetadata` 排空已接受的元数据。
该屏障不代表所有 FUSE RELEASE 回调已 join；任何后续快照漂移仍须失败，不能放宽比较或静默重试。

关键窗口用具体 core 的 `SetAttr` 将权威根目录权限改为 0755，故意模拟一次
需要通知的 daemon 侧修改。正常组仅发送普通 `EntryNotify(1, warmName)`，
要求真正返回 OK，随后降权 CREATE 必须精确返回 EACCES；完整 Namespace
快照、原文件及预热文件内容必须保持不变。根协议 NodeID 的 1 是保留常量，
不能推广为任意存储 inode 等于协议 NodeID。

独立负控不发显式通知，必须观察到旧权限允许 CREATE，并核对恰好一个新
inode/dentry、分配水位、属主、权限和内容，其他状态不变。如果负控也被拒绝，
测试明确失败并标记无区分力，不能用正常组的拒绝单独认定修复通过。
允许后的正常 CREATE 仍保留产品既有 prefence，没有为了负控关闭业务围栏。

关键窗口内父进程的内容校验均使用 core Lookup/OpenData/ReadAt/Release，不从
挂载路径查询父目录。ReadAt 内部归还读结果，helper 返回前 Release 句柄。
子进程原有控制文件读取仍保留；通知后它可能触发权限刷新，因此不把 GETATTR
归因于 CREATE 本身。窗口结束后，挂载 chmod 恢复 0777，再验证成功 CREATE。
这是受控通知合同探针，不提供多 writer 或跨导出一致性保证，也不覆盖 DeleteNotify 或 ACL。

两位独立源码审阅未发现静态阻断。一次 gofmt 输出到新文件，未格式化原文保留；
只将该新测试加入精确的历史 1,584 文件副本，冻结为 1,585 文件后，执行一次：

```bash
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=8 GOFLAGS= GOEXPERIMENT= \
  taskset -c 8-15 /usr/local/go/bin/go test -mod=readonly -c \
  -o <owned>/validation/cpfs-parent-entry-dac.test ./export/fuse
```

编译于 17:33:29.168844–17:33:34.639488 UTC 完成，退出 0，耗时 5.471 秒，
stdout/stderr 为空。ELF 为 52,815,117 字节，SHA-256 为
`b5a59bd97ff04d7e74b232c513b128dfa2a06776cf23be4e4cc97b2bc2210df8`。
编译前后源码清单、历史副本和安装二进制核对一致，编译进程组已退出，
保存的起止模块表与挂载表相同，`cpfs_fuse` 未加载。

编译未执行测试 ELF、init、凭据切换、设备打开、模块操作或挂载。
真实验证仍须先完成此前待确认的基础并存模块身份检查，再使用修正后的内核候选
运行本专项、既有 DAC 及晚回复窗口；这些未来数量不能计为通过数，也没有 XFS 达标结论。

后续[普通 FUSE 派生验证](metadata-fuse-standard-entry-validation-20261117.md)已在原内核
验证夹具正负控，但不替代此私有候选回归。叶名按实际 `meta.EngineBolt="bbolt"`
更正，原 JSON 中的 bolt 文本保留为历史准备记录。

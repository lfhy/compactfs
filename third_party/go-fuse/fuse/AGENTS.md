# fuse：依赖的设备、协议与挂载实现

继承[根约定](../../../AGENTS.md)与[依赖补丁指南](../AGENTS.md)。保留上游模块路径、许可证和协议职责，不引入 compactfs 业务或私有内核协议。

- Linux direct mount 将 `dev/suid/exec/atime` 及其反向选项转为 VFS flags，从 filesystem data 中移除这些独立选项。未知选项仍原样转发，选项顺序及显式 `DirectMountFlags` 语义保持。
- compactfs SDK 自动请求 `noatime`；真实 `DirectMountStrict` 挂载必须成功且 mountinfo 包含该标志，不能依靠 fusermount 回退掩盖参数错误。
- FD、请求及通知所有权按父指南维护。实验用 ServeDone 观察器保留在隔离树，不作为生产 API 引入。

验证：根模块全量纯 Go test/vet/build；挂载修改另做同机真实 SDK 正反例与 race。普通 FUSE 权限测试不替代私有模块、ACL 或性能资格，记录见[标准 EntryNotify 验证](../../../docs/metadata-fuse-standard-entry-validation-20261117.md)。

- Direct mounts may set `MountOptions.DevicePath` and `MountOptions.FilesystemType` for an explicitly provisioned compatible device/filesystem pair. A custom pair requires `DirectMount` or `DirectMountStrict`; fusermount cannot safely discover a non-standard device. Empty fields preserve `/dev/fuse` and `fuse.<Name>`. This is a transport selection hook, not a new FUSE wire protocol; compactfs's optional `cpfs` module uses it while ordinary mounts continue using stock FUSE.

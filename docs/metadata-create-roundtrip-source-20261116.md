# 冷创建往返与父权限属性失效核验（2026-11-16）

准确发行版源码确认：冷名字处于 `d_in_lookup` 时，`O_CREAT|O_EXCL` 仍先经过 LOOKUP，再发送 CREATE。目录修改前的属性失效通知和成功后的内核目录更新都会使权限字段失效，下一次权限检查可能需要 GETATTR。现有用户态参数不能在保留权限、一致性和同步 fence 的同时消除这些步骤。此结论是源码与既有请求证据的交叉核验，**没有新性能测量、内核补丁或部署**；整体 XFS 目标仍未达到。

完整来源、文件哈希和现有计数见[JSON](metadata-create-roundtrip-source-20261116.json)。本轮只在 CPU0 读取环境、源码与已结束的报告；没有构建、加载、卸载模块或改动在线挂载。另行开展的通知报文候选不属于本页证据。

## 绑定当前机器的源码

运行版本为 `6.12.0-211.73.1.el10_2.x86_64`，AlmaLinux 10.2。安装 RPM 记录的源包为 `kernel-6.12.0-211.73.1.el10_2.src.rpm`。官方[对应 release tag](https://git.almalinux.org/almalinux/kernel/src/tag/kernel-6.12.0-211.73.1.el10_2)固定到 commit `16929448f35637fd512fa804e898070ff14d0be6`；`Makefile.rhelver` 的 release 为 `211.73.1`，其 FUSE UAPI 头与本机同版本 kernel-devel 头逐字节一致。

本机 devel 树只有构建头和 `Module.symvers`，没有完整 FUSE/VFS 源文件。本轮从该官方 commit 取得相关源文件；版本、头文件及发行补丁核对不等于重现 `vmlinuz`，也没有逐函数反汇编证明运行二进制。后续不能用 vanilla v6.12 代替这份发行版源码。

## 已有请求记录

从[上一轮原始报告](/data1/compactfs-eagain-fuse-jeubhopy/formal/report.json)抽取 24 个 FUSE CREATE 窗口，每窗 100,000 次 `O_CREAT|O_EXCL|O_WRONLY` create-close，操作错误均为零。下表为每组六个相邻计数窗口的最小值～最大值；candidate 是上一轮未采用的 EAGAIN 候选，并非当前主线。

| 实现 | 并发 | LOOKUP 计数 | GETATTR 计数 |
| --- | ---: | ---: | ---: |
| baseline | 1 | 100,015～100,020 | 100,013～100,019 |
| baseline | 16 | 100,045～100,076 | 101,802～105,635 |
| EAGAIN candidate | 1 | 100,010～100,018 | 100,009～100,016 |
| EAGAIN candidate | 16 | 100,047～100,083 | 101,470～105,641 |

这些窗口还包含路径和诊断请求，没有逐 NodeID、逐操作配对或内核 reason，不能把所有 GETATTR 直接归给父权限检查，也不能据此估算消除后的吞吐。历史[父请求 trace](metadata-parent-request-trace-20261113.md)在其独立小窗口中确认 2,368 个 GETATTR 全部指向实际父目录；[创建 trace](metadata-create-wall-trace-diagnostic-20261114.md)的两窗各 32,768 次 CREATE 对应 32,768 次 ENOENT LOOKUP；[客户端等待诊断](metadata-create-client-wait-diagnostic-20261114.md)记录了 `fuse_atomic_open → fuse_lookup → request_wait_answer`。它们的版本、插桩和计时边界保持各自报告的限制，本轮未重新采集。

## 冷名字为什么仍需 LOOKUP

[准确 vendor 的 `fuse_atomic_open`](https://git.almalinux.org/almalinux/kernel/src/commit/16929448f35637fd512fa804e898070ff14d0be6/fs/fuse/dir.c#L732)对 `d_in_lookup` 无条件先执行 `fuse_lookup`，没有 `O_EXCL` 特例。得到负 dentry 后才发送 CREATE；若已存在，则返回 VFS 的普通打开完成路径，最后由 VFS 为 `O_EXCL` 返回 EEXIST。缓存中已解析的名字不应概括为每次都先查一次。

跳过 LOOKUP 需要同时解决以下语义，当前没有已证明安全的补丁：

- CREATE 成功当前使用 `d_instantiate`；[准确 dcache 实现](https://git.almalinux.org/almalinux/kernel/src/commit/16929448f35637fd512fa804e898070ff14d0be6/fs/dcache.c#L1855)禁止它处理仍在并行 lookup 的 dentry。候选必须处理发布、哈希、引用及 VFS `d_lookup_done` 的完成责任。
- ENOSYS 仍须记住 `no_create` 并恢复原 LOOKUP→MKNOD→OPEN 回退。非 EXCL、已解析 dentry、只读及权限失败路径保持原有规则。
- 原 LOOKUP 命中已有名字时不会分配 CREATE 资源或调用 `get_create_ext`。直接 CREATE 可能先遇到 ENOMEM、LSM/security 扩展或用户态 Create 前置错误，改变原 EEXIST 优先序。尚未发送的准备失败与可能已经提交的请求不能混同重试。

## 小时 TTL 为什么仍有父 GETATTR

[`fuse_permission`](https://git.almalinux.org/almalinux/kernel/src/commit/16929448f35637fd512fa804e898070ff14d0be6/fs/fuse/dir.c#L1544)只需要 `MODE|UID|GID` 判断缓存权限是否有效；任一字段失效或原租约过期，会经 `fuse_perm_getattr → fuse_do_getattr` 发送 GETATTR。当前实现有两处使这些字段失效：

- CPFS 修改前同步执行 `InodeNotify(parent,-1,0)`。[内核接收路径](https://git.almalinux.org/almalinux/kernel/src/commit/16929448f35637fd512fa804e898070ff14d0be6/fs/fuse/inode.c#L517)先推进 `attr_version`，再使整个 `STATX_BASIC_STATS` 失效并清 ACL 缓存；负 offset 只跳过数据页失效。它没有把 `i_time` 直接清零。
- CREATE 成功后，`fuse_dir_changed` 再次失效全部 basic 属性并推进目录 `i_version`。CREATE 回复携带子文件属性，没有父目录属性。

因此租约尚未过期也可能刷新。仅改通知或仅改 `fuse_dir_changed` 都不足以消除这条链。现有通知只有 ino/off/len，没有属性 mask；STATX 的 mask 不能配置权限路径的 GETATTR。重复读取、延长 TTL、删除 fence 或关闭 `default_permissions` 都不能作为等价优化。

可进一步评审的方向是新协商能力：保留原 `attr_version` fence 和权限租约，只对已证明不改父权限的操作失效非权限字段，同时让 `fuse_dir_changed` 使用对应窄 mask。通用修改、chmod/chown、权限投影、未知 Access/wrapper 仍全失效；晚回复、并发属性修改、单一 `i_time`、ACL、失败和旧内核回退都需独立验证。这仍是双端设计，尚未实现。

## 后续实验边界

[外部评审方案](/data1/compactfs-create-roundtrip-source-aarfa5t3/patch-plan.md)列出准确源码的离线构建条件及并存 `cpfs_fuse` 的改点。并存副本需要独立 FS、控制 FS、设备动态 minor、sysfs/slab/trace 名称，并处理 28 个导出符号；go-fuse 也必须显式使用对应设备和挂载类型。改一个 `.ko` 文件名不足以隔离，mount namespace 也不隔离宿主内核故障。

本轮没有模块源码补丁、构建产物、加载或性能结果。后续先独立核验并存基础的协议与语义，再分别验证单个候选的请求计数和兼容性，之后才比较真实 FUSE/XFS 吞吐；权限、同步通知、Flush/Release/FORGET 和 fsync 边界保持完整。当前没有证据支持承诺能追回多少 XFS 差距。

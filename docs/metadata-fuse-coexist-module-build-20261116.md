# 独立 FUSE 基础模块的离线构建（2026-11-16）

准确 AlmaLinux vendor 源码的独立命名副本 `cpfs_fuse` 已完成一次外部模块构建，
modpost/链接及 24 项静态 ELF 检查通过。**尚未加载或挂载**，没有加入 LOOKUP
或属性 mask 优化，不提供运行并存、故障隔离或性能收益证明。
完整输入、日志及产物哈希见[配对 JSON](metadata-fuse-coexist-module-build-20261116.json)。

本步为[冷创建源码核验](metadata-create-roundtrip-source-20261116.md)的后续基础准备。
来源为官方 tag `kernel-6.12.0-211.73.1.el10_2`、commit
`16929448f35637fd512fa804e898070ff14d0be6`，使用本机同版本 kernel-devel、
原 .config/generated headers/Module.symvers；GCC 14.3.1 与 vendor compile.h 一致。
源码及 GPL 标记保留在外部实验目录，本仓库没有加入该内核源码或模块产物。

独立副本区分 filesystem、misc device、sysfs、slab 标签、trace 和 alias；
misc minor 改为动态分配，封闭副本删除 28 个 exports，内部定义保留。
实际构建选入 12 个对象，含原条件 DAX/PASSTHROUGH，不含 CUSE/virtiofs。
协议值、权限、通知、Flush/Fsync/FORGET 和生命周期保持原实现。
标签分离不能证明 slab 物理独占，模块仍共用宿主内核。

唯一构建固定 CPU0、make -j1，13:11:29–13:11:39 UTC 返回 0，耗时 10.9824 秒。
产物大小 5,762,904 B，SHA-256：
`d6ca7f4acc71b452f56531a3c52d9b71e71d52bf2c53cf1a4917621af4ed18b6`。
vermagic 与本机 `6.12.0-211.73.1.el10_2.x86_64` 一致，license 为 GPL，depends 为空；
只有四个新 alias。356 个 undefined 符号均匹配准确 devel Module.symvers，
没有旧 FUSE/trace 符号导入；自身 export 表为空。

构建因缺少 vmlinux 而跳过 BTF，环境也缺 pahole；最终模块没有 BTF 或签名。
符号 CRC、实际加载策略、运行注册、设备节点、权限/通知语义和卸载仍需验证。
Go direct-mount 接入目前只有设计，尚未实现或构建；改 FsName/Name 不能选择新模块，
未来需明确打开新 device、使用新 filesystem type，并禁止回退 fusermount。

原评审源包、kernel-devel 全部 17,811 常规文件/19 symlink 以及 19 份复制源码前后不变；
自有构建进程已退出，mountinfo 与模块列表前后相同。没有 modules_install、加载、
卸载或重启，产品源码、安装二进制及生产挂载未修改。这里没有新增性能测量。

# 普通目录项通知的父属性失效修正（2026-11-17）

本轮修正的是[离线父属性 mask 候选](metadata-fuse-parent-mask-offline-20261116.md)，
没有修改已安装的 compactfs 或运行内核。旧候选把共用的 `fuse_dir_changed`
改为窄失效，也影响了普通 INVAL_ENTRY/DELETE，违反普通通知保留原语义的约定。
因此旧候选的编译成功不能作为这项语义正确的证据。

## 发现的回归边界

普通通知经 `fuse_reverse_inval_entry` 调用 `fuse_dir_changed(parent)`，原实现
使父目录的全部 BASIC 属性失效。旧候选启用 `cpfs_parent_attr_cache` 后，
同一调用却保留 MODE/UID/GID 的有效状态，而普通目录项通知并没有证明这些属性未变。

源码可构造的反例是：父目录 0777 已被缓存、租约未过期，daemon 将其改为 0755，
仅对一个仍有缓存的子项发送普通 INVAL_ENTRY。旧窄 helper 不失效权限字段，
下一次写权限检查可能继续使用 0777。这不是实际运行得到的权限泄漏报告；
当前受限 SDK 的额外完整 inode 通知可能阻止该序列。但候选本身仍须保留普通通知合同。

## 修正范围

原名 `fuse_dir_changed` 恢复为准确 vendor 源码的完整函数：完整属性失效及原有
i_version 更新。普通 `fuse_reverse_inval_entry` 继续调用它，函数本身也保持 vendor 原文。
新增的 `cpfs_namespace_dir_changed` 只在显式 opt-on 时使用窄 mask；off 时调用原完整 helper。

仅六个已知命名修改调用点使用新 helper：CREATE、共享 create_new_entry、UNLINK、
RMDIR 及 RENAME 的两个父目录。共享创建路径也服务 MKDIR/MKNOD/SYMLINK/LINK；
前提是这些操作不改变父目录权限或 ACL，新子项继承 ACL 不等于修改父 ACL。
其余私有通知、payload 检查、属性版本围栏、TTL、权限和 ACL 代码不变。

这是恢复 vendor 行为，没有增加普通通知的保证：找不到缓存 child 时仍按原路径返回；
原 full helper 本身也不新增 attr_version 围栏或立即清除 ACL。不能把它描述为新的全字段同步协议。

## 验证范围

新副本、补丁、静态核对及离线构建记录由[机器记录](metadata-fuse-parent-mask-entry-notify-20261117.json)绑定。
结构检查必须联合验证 helper 与调用关系：旧 reverse 函数文本本来就与 vendor 相同，
仅检查它的文本会漏掉所调 helper 已改变。旧候选的预期结构失败与新候选通过，
均属于源码核对，不是内核运行的失败/通过。

新副本共 19 个源文件，仅 dir.c 相对旧候选改变。一次 CPU0、`make -j1 modules`
离线编译在准确的 `6.12.0-211.73.1.el10_2.x86_64` kernel-devel 和 GCC 14.3.1 下
完成，耗时 10.864 秒。26 项 ELF 检查通过；实际链接 12 个对象，357 个外部符号
均匹配对应 Module.symvers。模块 5,767,144 字节，SHA-256 为
`2ca53eefad057246168eac107d98f5bbc396e8ebabddbaf0713434fc1eb7961f`。

源码与 kernel-devel 核对不变；保存的起止挂载表、模块表及安装二进制一致，
自有构建进程组已退出。模块未签名且缺少 BTF，没有安装、加载、设备打开或挂载；
也没有执行 Go 编译、权限探针或性能负载。准备 freeze 保留编译前原状态，后续构建
结果单独记录，没有把旧准备记录改写为运行通过。

真实普通通知、权限拒绝、晚回复和性能资格仍待模块验证。现有
[SDK 权限回归](metadata-fuse-parent-mask-dac-compile-20261116.md)及
[CREATE 窗口测试](metadata-fuse-parent-mask-offline-20261116.md)只有编译证据，不能据此
宣称新内核已通过运行回归、提高吞吐或达到 XFS。普通通知的专项运行回归也仍需补齐。

后续[普通 EntryNotify 专项](metadata-fuse-parent-entry-dac-compile-20261117.md)已补齐源码、
正负控审查和一次隔离编译；六个未来测试叶尚未运行，原有运行资格缺口仍保留。

# 2026-11-12：持久扩展属性回归

clean `959bf2cbfb69e8b520cb4fb9f693ee852de69e00` 在 Bbolt/Pebble 各完成14项原规模上游用例，合计 **28 PASS、0 FAIL、0 NOTRUN、0 HARNESS_ERROR**，全部为第一次执行。逐项状态、源码与二进制摘要、原始路径见[机器可读报告](xfstests-xattrs-validation-20261112.json)。

| 引擎 | PASS | FAIL | NOTRUN | HARNESS_ERROR |
| --- | ---: | ---: | ---: | ---: |
| Bbolt | 14 | 0 | 0 | 0 |
| Pebble | 14 | 0 | 0 | 0 |

上游为未修改脚本及预期的 `xfstests-dev d07dca72d2455f4ba8c660ad4c008541ccccb707`。选择为 generic/020、037、337、377、486、523、533、611、618、728、806、097、403、062；最后三项涉及 trusted 属性，062同时验证特殊节点的类型限制。020保留1000项属性及65,536字节单值，037保留1000次并发读，403保留100轮增删，728保留原有时间等待；TIME_FACTOR/LOAD_FACTOR均为1，每例预算600秒。

[旧完整809项基线](xfstests-full-generic-20261112.md)中的失败保持原样；[缓存策略验证](fuse-cache-policy-validation-20261112.md)中020/037/062的NOTRUN也不回填。这次只重新执行上述14项，未重新遍历整个generic套件。

## 实现与检查

属性按inode保存在独立xattrs键空间，Set/Remove与ctime同事务修改；硬链接、打开后删除、历史、备份、跨引擎迁移、命名空间替换及确定复制保留完整原始字节。普通stat、目录页与首次数据manifest加载不复制属性payload，普通chunk发布保留更新后的属性。具体API、权限、容量和同步边界见[扩展属性](xattrs.md)。

root对上述clean产品完成纯Go全仓test、vet、trimpath build，以及启用真实挂载的meta/core/files/FUSE四包race，均退出0。额外active journal用例在两个原生引擎和持久Local/raw上验证非空epoch→修改属性→新epoch→backend Sync→重开，并逐个恢复四个历史版本，确认旧base不会覆盖新属性；正常及race均通过。该用例只停止并等待自有fixture的idle checkpoint goroutine，以确定覆盖非空epoch；前台公共路径保持原样。

真实内核用例另覆盖64KiB二进制值、非UTF-8/斜杠/255字节名、空值、CREATE/REPLACE、缓冲不足、失败ctime、硬链接、orphan FD与DB重开；降权子进程验证补充组、sticky及trusted名单过滤。签名WebSocket测试验证名字和值、只读/读写权限、相同inode号跨命名空间隔离及活动direct租约拒绝属性修改。remote-policy的内核测试使用本地Access包装，不能当成跨物理机证明。

发布程序SHA256为 `f5d13519d81c1d732dd232596237241bb313944d0b1ff64e01fda6af663c67ed`；SDK挂载helper为 `021d6a49e2acbcc0195510791196f8fb679538e0824e1f182625ff372b4b0224`。发布构建记录CGO_ENABLED=0、上述revision及vcs.modified=false。

## 运行范围与收尾

两引擎顺序运行，每例使用新建的TEST/SCRATCH卷。helper使用Local/raw、4MiB chunk、4 workers、backend Sync、32MiB解码缓存，无staging/history/backup，默认本地cached/write-through，不启用WRITEBACK_CACHE；nodev/noatime/nosuid保持生效。该运行不代表生产五盘Array、远程元数据缓存或吞吐测量。

工作区为本轮新建的256GiB sparse普通文件，先格式化这个新文件，再动态分配loop挂载XFS。私有mount/PID namespace配合新建16GiB、8CPU时间配额、2048任务cgroup；未授权全局VM操作。namespace不虚拟化宿主sysctl或设备，逐例state guard仍须执行。

独立审计核对全部28份原始XML、536份挂载证据与162份helper关闭报告及其SHA，全部一致。每例guard before/after退出0，helper退出0，cleanup_safe/safe_to_continue为true；两份bootstrap无错误，测试leaf为空。新cgroup的memory/pids事件及CPU节流计数均为0；审计时parent仅保留本轮keeper，资源收尾随后将其停止。

本轮已正常卸载工作区，在同一已验证loop FD上确认归属并清除映射，关闭FD后验证实际解绑及无image关联。复制前、复制后、副本及恢复的四份完整清单均为1,406项，SHA256为 `dea6f67540e86d2398993ce49c28c5697c6dcb9b204eb11d81181cd274570bbd`；全部原始路径恢复并校验后，才删除本轮image、停止精确owner unit。unit为inactive，loop无backing，释放退出0；最终记录及清理后原报告/XML的SHA复核由配对JSON绑定。当前 `/cpfs` 继续使用此前匹配schema6的e872f6c程序；本轮没有替换其二进制、配置、数据或物理盘。新程序使用schema7/history06/batch5/files9/10并明确拒绝旧格式，不将隔离卷的通过描述为生产部署完成。

## 仍有的边界

POSIX ACL仍未提供，system.*逐名返回EOPNOTSUPP。早期实际实验发现cached写入会清除file capability，但direct写入在两引擎均保留旧值；原失败日志和实验源码保留。本次没有声称修复killpriv，而是在共享core、RPC和FUSE明确拒绝security.capability Set、Get按ENODATA隐藏、List过滤，Remove允许清理。后续须完成所有数据写路径的共同权限清除后才开放该属性。

上述检查是功能和兼容性证据；没有新增XFS对照或FUSE吞吐基准，不把减少payload复制解释为已测得吞吐提升。完整POSIX、ACL、exportfs以及其他旧基线失败仍需独立推进。

# 持久扩展属性

FUSE 支持 `user.*`、`trusted.*` 和普通 `security.*` 扩展属性。属性属于 inode，硬链接共享；打开后删除的 inode 保留属性，最后 owner 释放并回收 inode 时才删除。普通文件、目录及特殊节点的名字空间权限由 Linux VFS/LSM 与 FUSE 适配器处理，不把属性存到挂载进程的临时缓存。

```bash
setfattr -n user.example -v value /cpfs/file
getfattr -n user.example /cpfs/file
getfattr -d -m . /cpfs/file
setfattr -x user.example /cpfs/file
```

`user.*` 仅允许普通文件和目录，读写权限、目录 sticky 规则沿用内核。`trusted.*` 需要 CAP_SYS_ADMIN，列举时过滤无相应能力的调用者；UID 为0并不等价于拥有该能力。普通 `security.*` 由内核 LSM 规则决定，不能统一当作 owner-only 属性。

当前明确不提供 POSIX ACL，`system.*` 返回 EOPNOTSUPP，不协商 ACL 能力。`security.capability` 也不开放：Set 返回 EOPNOTSUPP，Get 返回 ENODATA，名单隐藏，Remove 仍可清理低层镜像中的已有值。原因是强制 direct I/O 的写路径还没有共享 killpriv 机制，不能只验证 cached 模式便允许所有路径保存可执行特权。此边界同样在 core.Access 和 files RPC 生效。

## 原子性、边界与存储

Set 接受0、XATTR_CREATE=1或XATTR_REPLACE=2，替换是原子的；重复 CREATE 返回 EEXIST，REPLACE/Remove 缺失属性返回 ENODATA。空值属于已存在属性。name 是包含名字空间前缀的原始字节串，允许斜杠和非 UTF-8，长度1..255且无NUL；单值最多65,536字节。每 inode 最多4,096项、值总量最多1 MiB，超容量返回 ENOSPC。

List 返回按原始字节排序的NUL分隔名单。Linux名单上限65,536字节，超出返回 E2BIG；调用者的Get/List缓冲不足返回 ERANGE。存储层先检查原始完整名单上限，再由导出过滤隐藏名字，因此大量隐藏属性也可能触发 E2BIG。不能将这个上限误解为整个 inode 只能存64 KiB属性。

每个值位于独立的 `xattrs` bucket，键为大端64位inode后接原始name字节。Set/Remove仅修改一个属性键和inode的ctime，二者在同一事务接收/提交；mtime、atime、数据引用及目录项保持原有语义。属性修改遵守既有元数据同步边界，普通成功不新增逐次fsync承诺，文件fsync、目录fsync或同步操作建立持久化边界。

Namespace保留不可变属性map，修改只复制map项和新value；Get值、完整Snapshot/history拥有独立副本。Lookup/Getattr/目录页不携带属性blob，普通chunk及权限发布不扫描或重写整个属性bucket。无staging句柄首次加载使用GetDataEntry，只复制数据manifest。完整历史、备份和维护仍需复制完整属性，不能将这些优化描述成所有元数据操作都是O(1)。

## SDK、远端与恢复

`core.Access` 提供 GetXattr、SetXattr、ListXattr、RemoveXattr，按inode访问；ListXattr返回NUL分隔原始字节。SDK本身不模拟宿主用户权限，调用方拥有所持Access的权限边界。afero.Fs标准接口和NBD协议没有xattr操作；应用可通过所持Access调用，NBD/Afero的普通数据和属性更新保留已有扩展属性。此能力无新增CLI/TOML存储开关。

files控制RPC用显式字节字段传name/value，保留非UTF-8。Set/Remove是不可自动重放的writer操作，Get/List是reader查询；所有请求仍绑定认证namespace并经过权威Gate。活动direct写租约挡住同inode的属性修改，完整ExternalVersion包含按字节排序的属性名和值。远端认证继续是整卷只读/读写权限，不声明服务端逐inode POSIX ACL。

历史preimage保存完整属性。属性修改进入同一history/journal门禁并先完成已有epoch的checkpoint；明显拒绝在记录新preimage前完成校验。文件恢复向新inode复制完整属性，目录原地恢复在一笔事务替换权限、时间和整组属性。备份、bbolt/Pebble迁移、单命名空间恢复与确定复制均保留属性键。

元数据schema为8，历史为CPFSHV07，复制批次为6，files默认/命名空间协议为13/14；卷格式为2、codec registry为3。旧schema7、history06、batch5及旧files协议明确拒绝，不自动升级已有卷。切换开发版本须使用匹配的新卷或保留原卷和对应二进制，不能用新程序猜读旧格式。

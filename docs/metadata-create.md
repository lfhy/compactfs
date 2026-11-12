# 元数据创建事务

`fs/meta/create.go` 为 `Namespace.Create`、`Symlink` 和 `CreateDevice` 保存新 inode、目录项和父目录时间。创建前仍在原有父目录锁内检查名字、预留 inode；引擎接收事务之后才发布 RAM 索引和变更记录。

新路径预先编码两份 inode 属性和一块键缓冲，异步回调持有不可变字节，直到引擎使用完成。事务写入新 dentry、新 inode、父 inode 和 allocator；不读取已有 inode、不克隆或比较空文件的 chunk manifest。allocator 仍读取持久高水位，只能前进，避免不同父目录按相反顺序入队或回调重试时重复分配 inode。父目录的 xattr、mode、UID/GID 和 atime 保留，mtime/ctime 与新条目使用同一写入时间。

这个调整不改变 `UpdateAsync`、复制 quorum、取消、`fsync` 或重开恢复的边界。准入失败不发布名字、父属性或变更事件；与原实现一样，已预留的内存 inode 编号可以留下空洞。返回成功不额外承诺每次创建已经独立持久化。

`create_test.go` 在 bbolt、Pebble 和 native 上验证各类型及根/非根目录、逐次写入和 allocator 读取失败的事务回滚、取消、异步准入拒绝、引擎等待期间可读的旧状态、延迟回调所有权，以及乱序和重复回调。性能数据须来自另外的真实挂载对照；减少事务准备工作本身不代表已经达到 XFS 的创建速度。

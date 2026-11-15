# ReadDirectory 闭文件属性快路径

## 变更

`FileSystem.ReadDirectory` 在 Namespace 返回属性页后检查 staging 和全局打开句柄计数。两者都为空时，页中的属性已经是当前值，函数直接返回；有 staging 或任一打开句柄时，保留原有逐项 `currentAttr` 合并，以继续反映未提交大小和时间。取消上下文仍在返回前检查，页游标、parent/name、chunk/xattr 清理和持久化边界没有改变。

## 证据

基线与候选都基于父提交 `4e95eee` 的本地内存 Namespace，10,000 个普通文件、4 KiB 目录页、关闭文件、同一进程重复读取属性页。候选墙钟中位数约从 1.775 ms 降到 1.223 ms（约 31%），分配量和返回字段保持一致。已有 core 回归和 race 测试通过；`lookup_test.go` 的打开文件场景继续覆盖 pending 属性合并。

这只是 core/Afero 属性页路径的局部测量。当前 FUSE 默认 READDIRPLUS 仍逐项创建 Node、登记 identity 和增加 lookup 引用；本变更没有改变这些协议步骤，不能据此宣称达到 XFS。

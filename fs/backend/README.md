# 对象存储 backend

`Backend` 提供 `Put`、`Get`、`Stat`、`Delete`、`List`，由 `chunk.Store.Backend`
注入。对象键是相对路径，`List` 按字符串前缀过滤，例如 `chunks/a` 能匹配
`chunks/aa`。命名空间仍由独立的 `meta.Engine` 保存。

| 实现 | 构造入口 | 适用范围 |
| --- | --- | --- |
| Memory | `NewMemory()` | 内存测试、临时存储，不提供重启恢复 |
| Local | `NewLocal(root)` | 本地磁盘；支持 FD 读取、不可变文件硬链接导入 |
| Afero | `NewAfero(fs, root)` | 调用方提供的 `afero.Fs`，通过流式接口存储对象 |
| Prefix | `Prefix{Base: objects, Prefix: "instance"}` | 在同一 backend 上划分对象键空间 |

## Afero 用法与边界

```go
objects, err := backend.NewAfero(afero.NewMemMapFs(), "/objects")
if err != nil {
    return err
}
chunks := &chunk.Store{Backend: objects, Codec: codec.Raw{}}
```

将 `afero.NewMemMapFs()` 换成应用已有的 `afero.Fs` 即可复用其他文件系统。
`export/afero` 则是将 compactfs 导出为 `afero.Fs`，两个适配方向不同。

- 写入先保存同目录临时文件，验证长度、同步并关闭后再 Rename，最后同步目录；
  输入读取、Sync、Close、Rename 失败均向上传播，发布前失败保留旧对象并清理临时文件。
- 底层必须支持文件原子 Rename、文件及目录 Sync。持久性以该 Fs 的实际保证为准；
  MemMapFs 的 Sync 是空操作，不提供磁盘持久化。不忽略不支持 Sync 的错误。
- 同一 root 只使用一个 Afero 实例写入，调用方不得绕过它修改对象。该实例内的
  `PutImmutable` 串行检查与发布；afero.Fs 没有通用的跨进程“不覆盖重命名”操作。
- root 应为由应用管理的可信目录，键不能逃逸 root；不将有外部修改者的符号链接树
  作为隔离边界。`.compactfs-put-` 开头的路径分量保留给临时文件，List 隐藏遗留临时文件。
- Put 返回前消费输入，不关闭调用方的 reader；Get 返回的 reader 由调用方关闭。
  取消在复制/读取边界检查，底层 Fs 的阻塞调用仍受其自身取消能力约束。
- 适配器不拥有或关闭传入的 Fs，也不将 afero.File 冒充 `*os.File`。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/backend ./fs/chunk`；并发检查使用
`CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend ./fs/chunk`。

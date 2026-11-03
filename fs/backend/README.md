# 对象存储 backend

`Backend` 提供 `Put`、`Get`、`Stat`、`Delete`、`List`，由 `chunk.Store.Backend`
注入。对象键是相对路径，`List` 按字符串前缀过滤，例如 `chunks/a` 能匹配
`chunks/aa`。命名空间仍由独立的 `meta.Engine` 保存。

| 实现 | 构造入口 | 适用范围 |
| --- | --- | --- |
| Memory | `NewMemory()` | 内存测试、临时存储，不提供重启恢复 |
| Local | `NewLocal(root)` | 本地磁盘；支持 FD 读取、不可变文件硬链接导入 |
| Afero | `NewAfero(fs, root)` | 调用方提供的 `afero.Fs`，通过流式接口存储对象 |
| S3 | `NewS3(ctx, S3Config{...})` | AWS S3 或支持条件写入的兼容对象存储 |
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

## S3 用法与边界

```go
objects, err := backend.NewS3(ctx, backend.S3Config{
    Bucket: "compactfs-data",
    Region: "us-east-1",
    Prefix: "volumes/example",
    // 兼容服务可指定 Endpoint: "https://s3.example.com" 和 UsePathStyle: true。
})
if err != nil {
    return err
}
chunks := &chunk.Store{Backend: objects, Codec: codec.Raw{}}
```

使用 AWS 官方 SDK v2 的[默认凭据链](https://docs.aws.amazon.com/sdk-for-go/v2/developer-guide/configure-gosdk.html)：
环境变量 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、可选 `AWS_SESSION_TOKEN`，
或共享配置、工作负载身份。库调用也可注入 `Credentials` provider 和 `HTTPClient`。
Region 优先使用显式配置和 SDK 配置，均为空时使用 `us-east-1`。

- bucket 必须预先存在；构造函数不创建 bucket，也不修改其策略。对象放入独立的
  `Prefix/` 命名空间，List 自动分页并返回去除该前缀的键，ETag 作为不透明标识。
- `PutImmutable` 使用服务端 `If-None-Match: *`；412 映射为 `ErrExists`，409 冲突及
  其他错误向上传播，交由 SDK 或 chunk 重试。条件写不支持时返回错误，绝不退回覆盖写。
  语义依据 [S3 条件写入](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)。
- 上传验证长度并发送服务端校验的 `Content-MD5`。可 seek 的输入直接复用；其他 reader
  先以有界内存复制到 `TempDir`（默认系统临时目录），供签名和重试读取。
  临时文件在请求及重试完成或失败后关闭、删除；不关闭调用方的输入。
- 单对象使用原子的 PutObject，最大 5 GiB，不使用 multipart；通常 chunk 远小于此限制。
  Get 返回流由调用方关闭，不提供本地 FD 或文件硬链接导入能力。
- 访问需要对象的 GetObject、PutObject、DeleteObject 权限以及 bucket 的 ListBucket 权限；
  Stat/删除存在检查通过 HeadObject 完成。服务端加密等额外策略需配套授权。
- 切换对象后端不迁移元数据或 raw 缓存。恢复仍需要对应的本地元数据日志；
  条件对象发布也不提供多个命名空间写进程之间的协调。

当前 CLI 仍使用 Local；S3 可由嵌入应用注入。S3 自动化测试使用真实 SDK 连接本地
HTTP/TLS 测试服务，覆盖签名、校验、条件竞争、分页、重试与取消；未连接真实云端 bucket。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/backend ./fs/chunk`；并发检查使用
`CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend ./fs/chunk`。

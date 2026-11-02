# worker

导入路径：`github.com/lfhy/compactfs/codec/worker`，Go 包名为 `worker`。
本包将 chunk codec 放到可独立升级的算法进程中，通过 Unix socket 通信。

- `NewServer`：注册 `codec.Codec`，处理版本化的编解码请求。
- `NewClient`：连接算法进程，通过 `Client.Codec` 获取编解码代理。
- `StartProcess`：启动与监督算法进程，支持替换二进制后重新启动。
- `DeviceLock`：管理 FPGA 设备在算法进程之间的租借。
- `BuildVersion`：通过链接参数设置独立的算法进程版本。

Linux 使用只读输入 FD 和独立输出 FD 传输完整 chunk；其他情况下使用有界的
二进制 body。协议包括能力协商、超时、重试、输出长度验证和取消处理，使用纯 Go。

```go
import "github.com/lfhy/compactfs/codec/worker"

client := worker.NewClient(socket, timeout)
defer client.Close()
info, err := client.Connect(ctx)
// 检查 err 后使用代理；Name 对应已保存的算法格式。
algorithm := client.Codec("gzip")
```

为独立 worker 设置版本：

```bash
CGO_ENABLED=0 GOWORK=off go build \
  -ldflags '-X github.com/lfhy/compactfs/codec/worker.BuildVersion=codec-v2' \
  -o bin/compactfs-codec .
```

[`taskqueue`](../../taskqueue/README.md) 提供进程内的文件读写任务池，
`codec/worker` 提供算法进程服务。启动、升级和诊断见
[算法 worker 指导](../../docs/worker.md)。

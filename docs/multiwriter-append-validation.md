# 原子追加验证

测试覆盖[远端追加协议](../fs/cluster/files/README.md#原子追加)；环境见[实际验证环境](multiwriter-environment.md)。

```sh
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core ./fs/cluster/files ./export/afero
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/compactfs-append" .
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/append-client" scripts/verify-append-client.go
python3 -B scripts/verify-gateway-cluster.py --binary "$WORK/compactfs-append" \
  --work-root "$WORK" --mib 1 --append-client "$WORK/append-client" \
  --report "$WORK/gateway-append-final.json"
```

实际配置：一个持久单 voter Meta、独立 Auth、三个 Gateway，三个独立本地磁盘目录上的 Data 进程，raw、1 MiB 窗口、RF3/Meta 确认。两个独立进程先打开同 inode；Native 经 direct，Afero 经 proxy，各写 6 条 256 KiB 记录。非对齐初始 EOF 为 1,048,559，最终文件为 4,194,287 字节。逐条核对 12 个不同记录身份和无重叠 offset；另一个真实 FUSE 挂载比对每字节。Meta 收到 SIGKILL 后用原 namespace、placement 和 Raft 状态重启，重新挂载并读回同一完整文件。

有界集成用例另覆盖 fixed/FastCDC 的不完整窗口拒绝、旧计划过期后被替换、延迟 commit 被拒绝，以及 Data 上传失败时 EOF 不变。这个测试不代替实际进程恢复；实际进程结果也不能推断三 voter 选主、FUSE append 或性能。

以上检查退出码均为 0。工作目录 `/data1/cpfs-multiwriter-Racp62`，最终 runner 报告 `gateway-append-final.json`（9 项检查）；产品 SHA256 `408dc488dc027f3e87a12411a385361737e5f01c149c70fa0b705552b720724a`，客户端 helper SHA256 `90b61db1032e5f87c1f22283be446e51c343ea3c6c47d7f36f335bb3dfd5809c`，追加后文件 SHA256 `dec504a049bdd27d7dc2ca98a9a2c88528076e08bf75ae9954876814fc6746d1`。Gateway 端口 50125/56097/33359，Meta 58061，Data 58077/47413/58841；Meta 与 Auth 分别从 term 1 进入 2。

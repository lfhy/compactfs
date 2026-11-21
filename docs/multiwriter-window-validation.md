# 同文件独立窗口写入验证

同一个 inode 已存在的不同逻辑窗口可以同时上传不可变对象。每个确认仍要通过 RF3 对象校验和 Meta 事务；事务比较原文件长度与目标窗口的完整旧引用，只替换该窗口。先提交的其他窗口不会使后一计划失效，也不会被后一计划覆盖。写入同一窗口、扩大文件、追加和截断继续互斥。普通跨窗口 `WriteAt` 按窗口分别确认。

2026-11-21，在[实际验证环境](multiwriter-environment.md)用相同 loopback 进程布局、固定 1 MiB 窗口、raw 编码和 RF3 backend sync，分别验证 `fbb6430` 与本提交。预先扩展同一文件至一个 2 MiB 空洞。两个独立 Native writer 经不同 Gateway（Data direct 与代理）各写一个窗口；各自在发出首个真实 Data HTTP PUT 前等待对方。在释放前从另一 FUSE 挂载读到的仍是完整空洞。这里用屏障验证两个上传可以同时在途，不以此推算吞吐。

| 二进制 | 到达 Data PUT 前屏障的 writer | 结果 |
| --- | ---: | --- |
| `fbb6430` | 1 / 2 | 等待 6 秒超时；作为负控保留 |
| 独立窗口 CAS 候选 | 2 / 2 | 两次各确认 1 MiB；另一挂载读到两处完整内容；SIGKILL Meta、同库重启并重新挂载后 SHA256 仍为 `2c3a883ea292da84d86f9161cdb326b03d0e39bd7b6623ac7b315ac7db432b85` |

基线二进制 SHA256 `7f64e49025a2b85b79b84611b798e5348797f13a0f85a17698de9e1250b06bdf`，候选 `803100f875e129d64feb538841b40477208f5a1678537179f0414d59237b2cc2`，writer helper `df4e392640e21dee3f70ba7accbade40224b5c258e800840ece18575f2134252`。报告在本机隔离目录 `/data1/cpfs-multiwriter-Racp62/window-{before,after}.json`；进程、端口、发布顺序和错误均在报告。没有使用生产卷。

```sh
WORK=$(mktemp -d /data1/cpfs-windows-XXXXXX)
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/compactfs" .
CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$WORK/window-client" scripts/verify-append-client.go
python3 scripts/verify-gateway-cluster.py --binary "$WORK/compactfs" \
  --work-root "$WORK" --mib 1 --window-client "$WORK/window-client" --report "$WORK/result.json"
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core ./fs/cluster/files ./export/afero ./export/fuse ./export/blk
```

测试和构建均成功（负控为上述预期失败）。额外的 gzip/FastCDC HTTP 回归用相反顺序提交两个窗口，验证重叠、扩长、追加、截断在计划活动时被拒绝，且两处内容在随后读取时完整。实际进程回归是单 voter Meta，在一个主机上运行；没有用它替代[三 voter 分区验证](multiwriter-quorum-validation.md)或性能规模测试。

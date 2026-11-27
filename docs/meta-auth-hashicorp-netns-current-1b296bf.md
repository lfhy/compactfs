# 当前 HEAD HashiCorp 多数派网络门禁（1b296bf）

源码提交 `1b296bf78b9150c13b2defee58fd5f0abb49ef64` 后，使用同一纯 Go
`bin/compactfs`（SHA-256
`b24e50fec465d944909a5d5500d3517362726815c76bd8c7c5fe331c940bfbd2`）重新执行
Auth/Meta 的真实 Linux named-netns/veth 门禁。所有运行目录只在
`/srv/compactfs-xfs/disk4`，未触碰 `/data1`，测试结束清理成功。

| 运行 | 结果 | 秒 |
| --- | --- | ---: |
| Auth normal | PASS | 4.913 |
| Meta normal | PASS | 19.541 |
| Auth race harness | PASS | 7.214 |
| Meta race harness | PASS | 18.338 |

门禁覆盖多数派提交、失去多数派拒写、替代选主、旧状态重启和落后成员追赶。race
命令的 harness 使用 `CGO_ENABLED=1`，子进程产品 binary 仍是上面的纯 Go 构建，
因此不宣称 spawned product 的 race 资格。证据限于同宿主 Linux 网络隔离和真实进程，
不是跨物理机交换机故障、物理掉电或 HashiCorp 默认生产切换；Meta/Auth 默认 engine
与 native/WAL migration rollout 均未改变。

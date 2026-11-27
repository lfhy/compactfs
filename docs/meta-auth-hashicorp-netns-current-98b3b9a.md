# 当前 HEAD HashiCorp 多数派网络门禁

`98b3b9a` 在同一台 Linux 主机上重新运行了 Auth 和 Meta 的真实多进程 HashiCorp 网络隔离门禁。每个测试只创建自己的 named network namespace、bridge/veth、进程和 disk4 临时根；清理成功，未访问 `/data1`。

| 运行 | 结果 | 秒 |
| --- | --- | ---: |
| Auth normal | PASS | 5.786 |
| Meta normal | PASS | 16.772 |
| Auth race | PASS | 7.374 |
| Meta race | PASS | 16.918 |

门禁覆盖多数派提交、双 follower 隔离时拒写、替代选主、旧状态重启及追赶。Meta race 测试的 harness 使用 race 构建，但测试启动的产品 binary 仍是纯 Go binary；不能把它写成 spawned product 的 race 资格。

这证明的是同宿主 Linux 内核网络隔离和真实进程行为，不是跨物理机网络、交换机故障、物理掉电或正式 HashiCorp 生产切换。当前默认 Authority 仍是 weighted；本次没有改变 engine 选择、migration marker、FSM 格式或 rollout 状态。完整命令、环境、HEAD、ELF SHA 和限制见同名 JSON。

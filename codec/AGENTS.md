# codec：算法组合与 FPGA 调度

继承[根开发约定](../AGENTS.md)，接口说明见 [README](README.md)。

## 架构与入口

- `codec.go` 定义组合接口及文件能力；`cpu.go` 组合 `encoder` 和 `decoder`。
- `fpga.go`、`fpga_group.go` 维护硬件事务、核调度和健康状态；`multifpga*.go` 隔离新版 SDK 的可选构建。
- `prediction.go` 实现逐 chunk 的收益预测；`worker/` 将组合算法作为独立服务运行。
- 父包导入 encoder/decoder；它们不反向依赖父包。worker 依赖父包，父包不导入 worker。

## 开发思路

- 不依赖 `fs/`、FUSE 或 NBD，算法可以被其他 Go 程序独立调用。
- `Name` 表达实际存储格式；FPGA 与 CPU 生成的同格式数据应共用解码器，不能用设备模式代替格式标识。
- 硬件失败保留可解释的健康状态并按既定策略回退 CPU；预测只决定是否压缩，不改变原始数据。
- 新增算法同时考虑编码、解码、格式识别、worker 注册和 chunk 的 raw 回退，并更新 `codemap/`。
- 保持正式 SDK 依赖和带 build tag 的实验适配分离，不通过全局 Go 配置切换本地依赖。

验证：`CGO_ENABLED=0 GOWORK=off go test ./codec/...`；调度和对象复用变化追加对应 race 测试。硬件吞吐结论另附实机协议、镜像与数据校验记录。

- cluster 提供与文件系统解耦的有界远程压缩 HTTP 服务、能力/网络/队列成本调度和同格式 CPU 回退；发现、STS 和证明通过回调接入。结果完成编码摘要与原文解码校验后才交给 chunk.Store。

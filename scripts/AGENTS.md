# scripts：构建、基准与恢复验证

继承[根开发约定](../AGENTS.md)。这里是开发工具，不参与产品运行依赖。

## 架构与开发思路

- `build-fpga-worker.sh` 通过临时 modfile 连接本地 SDK，不改仓库依赖或全局 Go 环境。
- `benchmark-sdk.py` 提供共享挂载/fio 工具；其余 benchmark/profile 脚本覆盖特定读写、块模式、FPGA 与缓存场景。
- `verify-writeback-recovery.py`、`verify-refill-recovery.py` 验证恢复和回填边界，不用吞吐指标替代数据校验。
- 参数化二进制、数据集和工作目录，本机默认大文件工作区使用 `/data1`；在隔离目录保存命令、版本和结果。
- 明确数据归属，finally/退出处理只清理本脚本创建的进程、挂载、socket 和空闲设备；不得对已有卷自动 mkfs。
- fio 数据生成、write 返回、本地 fsync、backend 排空分别测量；读回校验必须从报告说明的缓存层实际发生。
- 临时文件、编译产物、profile 和大数据留在工作目录，仓库只保留工具及必要的小型报告。

验证：改动 Shell 用 `bash -n`，Python 做语法检查且不生成仓库内缓存；执行脚本前先阅读其挂载/设备操作，按受影响功能选择小规模验证。

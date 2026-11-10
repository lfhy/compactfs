# native：独立原生组件

继承[根约定](../AGENTS.md)。本目录维护有真实原生运行时需求的独立进程；产品 Go 构建仍保持 CGO_ENABLED=0，不把 C/SPDK 链接进 Go 引擎。

- [spdk](spdk/AGENTS.md) 拥有直接 bdev 对象日志服务、盘格式和 Unix socket 协议。
- 原生构建依赖显式指向独立 SDK 源码/构建目录；不自动安装系统包或操作设备。
- 真盘初始化、驱动和 hugepages 只由确认设备归属的操作者执行，测试使用本次独占的文件或设备。

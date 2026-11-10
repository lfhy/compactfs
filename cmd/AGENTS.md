# cmd：入口与命令注册

继承[根开发约定](../AGENTS.md)。`main.go`仍调用本包`Main`，本包仅准备实际flags schema、解析全局参数并注册子包的真实命令。

- 顶级[conf](../conf/AGENTS.md)拥有路径/单位/URL、全局`-gw`预处理、服务公共与端口实例配置及私密文件发布。
- [storage](storage/AGENTS.md)拥有本地mount/blk、setup、维护、worker及共享backend/metadata/codec/runtime构造。
- [cluster](cluster/AGENTS.md)拥有分布式CLI与进程生命周期；包名`clustercli`。
- 依赖单向：cluster→storage→conf，cluster也可直接使用conf；conf生产代码不依赖cmd，命令子包不得回导本包。根注册真实命令，不增加转发Run或镜像参数。
- 所有配置和CLI仍使用`github.com/lfhy/flag`。配置选择必须基于绑定后的实际FlagSet识别布尔值，保留`--metadata -gw`、`--`字面尾部和输出配置语义。
- `Main`别名和全局入口测试留根；白盒测试跟随实现，跨包接线使用公开配置/命令入口，不导出测试专用私有字段。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/...`；并发和关闭相关用`CGO_ENABLED=1 GOWORK=off go test -race ./cmd/...`。

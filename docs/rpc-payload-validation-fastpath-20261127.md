# RPC payload 预检去重

`fs/cluster/rpc.go` 的 RPC 请求和响应 payload 都由本进程的 `json.Marshal` 产生，然后才进入有界 writer 队列。此前 `fitsFrame` 再次执行 `json.Valid` 和紧凑/HTML 转义扫描，之后 writer 仍执行标准 `json.Marshal`。现在有界出站队列携带一个私有 `rpcOutbound` 来源标记：只有 client `Call` 和 server response 的本地 `json.Marshal` 成功路径设置它，`fastFrameSize` 才跳过重复预检；wire 解码、握手、取消和手工构造帧仍走完整检查。

该标记不改变 wire JSON、HMAC 输入、长度计算、标准最终 marshal 或写超时。writer 仍使用 `writeFrame` 的标准编码；标记只去掉发送前的重复 payload 语法/紧凑性扫描。payload 所有权仍属于创建该帧的同步调用，入队后不再修改。测试保留无效、空白、HTML/Unicode 和标准大小边界的保守路径，并验证本地 Marshal payload 的 fast size 与标准 JSON 长度相同。

此前 disk4 CPU 诊断把 `fitsFrame` 的 `json.Valid`/compact 扫描估为 Meta 采样 CPU 的约 0.26 秒（约 2.1%），这是旧窗口的调用树预算，不是本修改的端到端收益或吞吐资格。最终 Marshal、HMAC、quorum、Sync、RF3、确认边界和 wire 兼容性没有改变；尚未运行新的正式 A/B。

# 压缩预测

独立算法 worker 在整块压缩前预测压缩收益。默认从每个 chunk 的首尾和内部均匀抽取 32 段，总计最多 128 KiB，使用纯 Go `compress/zlib` level 1 试压。
当样本输出/输入比例大于等于 `0.94`，即估算节省不超过 6% 时，worker 直接返回 raw 标记，挂载保存完整原始 chunk。
CPU gzip、FPGA gzip 和 zstd 都可使用这个预检。

判断以 chunk 为单位，同一文件允许混合 raw 和压缩 chunk；后续 chunk 的内容变化会重新检查。
取样误判只影响空间收益，原始字节仍然完整保存。通过预测后，仍会执行原有的“实际压缩不变小就保存 raw”判断。
Deflate 取样比例是启发式估计，不是 FPGA 或 zstd 的精确输出大小。

## 配置

零配置启动默认开启 Deflate 预检。`~/.compactfs/config.toml`：

```toml
[worker]
check = "deflate"            # deflate | entropy | none
sample_size = "128KiB"       # 1 byte 到 64 MiB；大于当前 chunk 时使用整个 chunk
deflate_ratio = 0.94         # 0 到 1，样本输出/输入达到该值时跳过
entropy_threshold = 7.90     # entropy 模式：0 到 8 bit/byte
```

`deflate` 使用 level 1 取样试压，默认适用于 gzip 路径。`entropy` 只计算字节熵，速度更快，但高熵的重复数据可能被误判，因此默认采用 Deflate。
`none` 关闭预测，仍保留实际压缩后判断是否存 raw 的规则。
取样和 Deflate 缓冲在进程内复用，取样不会额外读取 backend 文件。

自动 worker 跟随挂载选项：

```bash
compactfs mount --codec fpga --worker-check deflate \
  --worker-sample-size 128KiB --worker-deflate-ratio 0.94 /mnt/compactfs

# 关闭预测，进行同参数对照
compactfs mount --codec fpga --worker-check none /mnt/compactfs

compactfs config set --key worker.check --value deflate
compactfs config set --key worker.deflate_ratio --value 0.94
```

外部 worker 自己配置预测策略：

```bash
compactfs worker --socket ~/.compactfs/run/codec.sock \
  --check deflate --sample-size 128KiB --deflate-ratio 0.94
```

`worker` 下的选项用于独立算法进程；`--worker-mode local` 是进程内对照路径，不执行此预检。
通过 `github.com/lfhy/compactfs/codec/worker` 创建服务时，在 `worker.ServerOptions.Predictor` 传入 `codec.NewPredictor(codec.DefaultPredictionOptions())` 的返回值即可开启；该字段为 nil 时关闭。

## 指标

```bash
compactfs stat --detail /mnt/compactfs
compactfs stat --json /mnt/compactfs
```

`codec_worker.prediction` 包含：

| 字段 | 含义 |
| --- | --- |
| `mode` | 最近使用的预检模式 |
| `checks` / `raw_bytes` | 已确认响应的预检次数及完整输入字节数 |
| `sample_bytes` / `nanos` | 累计实际取样字节数和预检耗时 |
| `skipped_chunks` / `skipped_bytes` | 提前跳过整块压缩的次数和原始字节数 |
| `errors` | 预检出错并继续正常压缩的次数 |
| `last_ratio` / `last_entropy` | 最近样本的比例或熵 |

这些计数属于当前挂载，跨 worker 重启累计，不包含共用 worker 的其他挂载。
`cpu_fallbacks` 独立记录 FPGA 失败后的 CPU gzip 回退；预测跳过不表示 FPGA 曾执行压缩，也不属于 CPU 回退。
`encode_operations` / `encode_nanos` 记录整个编码 RPC 阶段，包含预检、排队以及返回 raw 的请求，不能直接解释为 FPGA 硬件吞吐。

协议继续使用版本 1 和已有 raw 表示；历史 gzip、FPGA gzip、zstd chunk 的解码方式不变。

本机 10 GiB fio、mdtest、前后 CPU 用量和新旧 worker 互用结果见[基准记录](benchmark-v0.0.2-20261031.md)。

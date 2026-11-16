# FUSE 元数据计数索引筛选（2026-11-16）

本轮把 `rawFileSystem` 的六类元数据计数从每请求的字符串 `switch` 改成 `uint8` 索引，并让 `FileSystem` 提供索引观察器；旧的 `RecordFuseMetadata(string)` 形状保留为 SDK 回退路径。候选只改变诊断计数的调用表示，不改变 FUSE 回复、缓存租约、inode/lookup 引用或持久化边界。

focused `export/fuse`、`fs/core` 测试以及 `CGO_ENABLED=1` race 测试均通过。真实 A/B 使用同一 `/data1` 主机、独立 100,000 空文件目录、raw/local、bbolt、关闭 kernel metadata cache、6 轮 fresh 挂载、每格两次遍历，报告为 [`/data1/cpfs-metadata-index-ab-r6-20261116/report.json`](/data1/cpfs-metadata-index-ab-r6-20261116/report.json)。基线为 [`/data1/cpfs-final-20261116.bin`](/data1/cpfs-final-20261116.bin)，候选为 [`/data1/cpfs-metadata-index-candidate-20261116.bin`](/data1/cpfs-metadata-index-candidate-20261116.bin)。

| 工作负载 | 基线中位（项/s） | 候选中位（项/s） | 配对中位变化 | 胜出轮数 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 429,466 | 428,812 | −0.38% | 2/6 |
| `readdir-stat` | 406,331 | 407,116 | +0.29% | 4/6 |

变化处于噪声范围且方向不一致，候选已撤回；产品继续使用字符串观察器接口。该筛选只排除了一个很小的用户态计数开销，不能解释 FUSE syscall、回复写入和运行时调度造成的主要差距。

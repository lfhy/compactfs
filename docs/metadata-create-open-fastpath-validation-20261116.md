# CREATE 首句柄与新 inode 登记快路径（2026-11-16）

FUSE `CREATE|O_EXCL` 成功后，compactfs 已经持有本次创建返回的权威 inode 属性。原路径又通过 `OpenData` 重新读取一次 inode，并让 go-fuse 对新 inode 再探测 stable-attribute map。当前实现增加了两个只针对已证明条件的快路径：具体本地 `FileSystem` 用已返回的 `Entry` 在相同的 open/topology gate 下注册首个句柄；bridge 对成功的 `O_EXCL` 创建使用 `KnownUnique` 登记，保留 child、NodeID、lookup reference、handle 和 FORGET 记账。远端、包装类型和普通 LOOKUP 仍走原路径。

隔离 candidate `/tmp/compactfs-created-open-combined-cand` 通过 `export/fuse`、`fs/core`、`fs/meta` 普通测试和 FUSE race 测试。真实回归使用 `/data1` 上独立 fresh 卷，bbolt、raw、local worker、metadata-backup=false，20,000 次操作，3 轮交错；每轮操作后执行 `compactfs sync`，所有样本 `errors=0`。

| 操作 | 基线中位 | 候选中位 | 变化 |
| --- | ---: | ---: | ---: |
| create P1 | 13,801.6/s | 14,239.4/s | **+3.17%** |
| create P16 | 16,999.8/s | 17,276.4/s | **+1.63%** |
| unlink P1 | 20,356.0/s | 20,755.1/s | +1.96% |
| unlink P16 | 22,975.1/s | 23,553.3/s | +2.52% |
| rename P1 | 12,064.1/s | 11,999.2/s | −0.54% |
| rename P16 | 15,589.5/s | 15,473.7/s | −0.74% |

原始报告保存在 `/data1/cpfs-created-combined-ab-p{1,2,3}-{base,cand}-20261116/report.json`。这一步只证明 CREATE 路径的局部收益；bbolt 事务提交、FUSE 请求和系统调用仍是命名修改的主要成本，不能据此宣称 compactfs 已达到 XFS。

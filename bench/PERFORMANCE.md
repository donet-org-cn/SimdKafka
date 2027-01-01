# SimdKafka 性能与可靠性实测

简体中文 · [English](#english)

[v1.1.1 持续运行 21 小时与 Kafka 4.4.0 等工作量对照](results/v1.1.1-soak.md)包含每轮数据、内容校验、异常延迟及资源占用。

查看 v1.1.1 的[跨主机对照](results/v1.1.1-remote.md)、[内核态 CPU、纯写 P99 和出队诊断](results/v1.1.1-analysis.md)以及[与 Kafka 4.4.0 的短时预检](results/v1.1.1-preflight.md)。

[发布后跨主机复测与优化报告](results/remote-after-v1.1.0.md)比较了 v1.0.0、v1.1.0、优化 A 与 Apache Kafka 4.4.0，包含持续读取、送达延迟、单位 CPU 成本及并发写失败验证。下方保留发布时的历史数据。

## v1.1.0

### 同机新旧版本对比

2026 年 12 月 31 日，使用 8 vCPU、约 7.75 GiB 内存的 Linux 虚拟机和 .NET 10.0.11。基线为 v1.0.0 的 Broker 源码重新构建，候选为 v1.1.0 发布包。使用同一块卷、原生 TCP 回环、单副本、默认同步落盘、`acks=all`、无压缩，每批 32 条，每条 value 为 1 KiB。每版各跑 4 轮，先后顺序逐轮反转。表中为各指标的中位数。

| 场景 | v1.0.0 | v1.1.0 | 变化 |
| --- | ---: | ---: | ---: |
| 每个请求写 8 个分区，条/秒 | 10,040 | 12,397.5 | +23.5% |
| 8 条连接各写 1 个分区，条/秒 | 10,888.5 | 11,975.5 | +10.0% |
| 8 路读取并校验，条/秒 | 573,924 | 669,507.5 | +16.7% |
| 20 万个小批次启动恢复，毫秒 | 1,240.7 | 703.8 | −43.3% |
| 64 个空闲分区，每次请求和响应总字节 | 4,072 | 84 | −97.9% |
| 64 个空闲分区，零等待请求/秒 | 11,594.5 | 11,156.5 | −3.8% |

| 场景 | P95 毫秒，旧 → 新 | Broker CPU 秒，旧 → 新 | 峰值 RSS MiB，旧 → 新 |
| --- | ---: | ---: | ---: |
| 单请求多分区 | 67.78 → 76.10 | 1.88 → 1.13 | 78.6 → 76.6 |
| 8 连接写入 | 81.33 → 77.48 | 1.22 → 1.23 | 81.0 → 78.3 |
| 校验读取 | 5.46 → 5.11 | 0.27 → 0.33 | 82.5 → 80.4 |
| 空闲轮询 | 0.092 → 0.092 | 0.98 → 1.05 | 84.0 → 81.9 |

单请求多分区的写入吞吐增加，P95 上升约 12.3%。空闲会话明显省流量，即时空轮询的处理量仍略低。读取结果波动较大，旧版单轮为 37.4 万至 78.1 万条/秒，新版为 49.5 万至 72.1 万条/秒。读吞吐包含客户端 SHA-256 校验开销。

每个写入场景每轮写 65,536 条。两个场景合计每版 524,288 条，均在运行时和重启后验证分区、连续 offset 和批次摘要。空闲测试基于 Fetch v7，建立会话后轮询 5,000 次，未建立会话时发送全量请求。字节数包含 Kafka 帧头，不含 TCP/IP 头。启动测试使用单独的合成日志，每批 1 条、value 128 字节，从进程创建计至首次 TCP 连接成功，随后核对日志末端。未清理操作系统页缓存。

### 跨主机并发

单台 Broker、两台客户端，16 路生产、4 路读取、4 个分区，每批 64 条，每条 value 为 1 KiB。短测分别按旧版先跑和新版先跑执行两组，每组各版预热后分开写读两轮、混合一轮，每轮 131,072 条。另一次测试按新版、旧版的顺序分别持续至少 75 秒。吞吐和平均核数按有效负载时间加权，混合负载每条消息计一次。

| 场景 | v1.0.0 条/秒 | v1.1.0 条/秒 | 平均 CPU 核，旧 → 新 | 峰值 RSS MiB，旧 → 新 |
| --- | ---: | ---: | ---: | ---: |
| 纯写入 | 13,268 | 10,847 | 1.402 → 2.166 | 79.9 → 80.1 |
| 热缓存读取 | 719,089 | 487,438 | 1.042 → 1.385 | 81.2 → 81.3 |
| 边写边读，短测 | 10,426 | 10,647 | 2.114 → 2.187 | 87.6 → 86.9 |
| 边写边读，持续测试 | 16,977 | 16,432 | 0.254 → 0.394 | 89.1 → 88.9 |

远端短测的纯写和纯读发生回退。第一组纯写为旧版 15,199、新版 9,724 条/秒，第二组为旧版 11,773、新版 12,263 条/秒。热缓存读取在两组中均有回退，单轮仅持续约 0.16 至 0.39 秒。样本波动大，正式部署前请按实际存储和客户端负载复测。

持续混合测试中，新版运行 77.179 秒，19 轮核对 1,245,184 条，旧版运行 78.276 秒，20 轮核对 1,310,720 条。持续时间包含创建和清理测试 Topic。单轮生产请求 P95 的中位数由 181.54 降至 180.59 毫秒，读取由 136.67 降至 128.01 毫秒。持续混合吞吐回退约 3.2%，同时平均 CPU 使用量较高。

两次短测和持续测试共核对 4,128,768 条记录，分区、连续 offset 和 SHA-256 批次摘要均匹配。[逐轮数据 CSV](results/v1.1.0.csv) 中的 `loopback` 对应同机对照，`dist` 和 `repeat` 分别为两次短测，`soak` 为持续混合测试。跨主机命令的公共参数为 `--workers 8 --partitions 4 --records 64 --message-bytes 1024`。短测使用 `--rounds 2 --mixed --batches 128`，持续测试使用 `--duration-seconds 75 --batches 64`。

### 故障验证和复现

最终包在 8 路并发写入中执行了 5 次 `SIGKILL`。121 个已确认批次全部恢复，另有 17 个已写入但客户端未收到确认的批次。逐批匹配写入内容并核对幂等重试、消费组 offset、残缺尾批截断、运行时与重启时的损坏拒绝。限制写入文件大小后，已确认的 6 个批次保留。测试模拟进程崩溃和文件写入失败，未覆盖主机断电或存储设备虚报刷盘成功。

在 Linux 上从仓库根目录运行，两个 DLL 路径分别指向解压后的程序。比较脚本只使用新建临时目录，故障脚本需要一个尚不存在的输出目录。

```bash
python3 bench/compare_releases.py "$OLD_DLL" "$NEW_DLL" --rounds 4 --iterations 256
python3 bench/crash_recovery_test.py ./test-recovery-v110 "$NEW_DLL" --rounds 5
```

[同机脚本](compare_releases.py) · [并发脚本](distributed_kafka_bench.py) · [故障脚本](crash_recovery_test.py) · [版本下载](https://github.com/donet-org-cn/SimdKafka/releases/tag/v1.1.0)

## v1.0.0 与 Apache Kafka 4.4.0 的历史对比

以下测试在 v1.1.0 发布前完成，包含历史 10 分钟和 24 小时测试。

## 测试条件

2026 年 11 月 21 至 23 日，两种 Broker 依次使用同一台 8 vCPU、约 7.75 GiB 内存的 Linux 主机，两台独立客户端主机共发起 16 路生产请求和 4 路消费。测试使用原生 Kafka TCP、4 个分区、单副本、1 KiB 消息值、每批 64 条、无压缩和 `acks=all`。SimdKafka 合并刷盘后确认。Kafka 使用官方 JVM 发行包、1 GiB JVM 堆及 `log.flush.interval.messages=1`。

SimdKafka Release DLL SHA-256 为 `c3feb4b3f65b53df3ffe4dc8ec08f6f5087f274f932ed004103e35146717c01c`。

| 阶段 | 负载 | SimdKafka（条/秒） | Kafka 4.4.0（条/秒） |
| --- | --- | ---: | ---: |
| 快速 | 纯生产 | 18,173 | 10,229 |
| 快速 | 热缓存消费 | 776,033 | 671,361 |
| 快速 | 边写边读 | 23,049 | 12,588 |
| 10 分钟 | 边写边读 | 19,765 | 11,718 |
| 24 小时 | 边写边读 | 19,947 | 10,362 |

| 24 小时边写边读 | SimdKafka | Kafka 4.4.0 |
| --- | ---: | ---: |
| 实际持续时间（秒） | 86,402.068 | 86,414.078 |
| 平均 Broker CPU（核） | 0.251 | 0.119 |
| 峰值 Broker RSS（MiB） | 107.3 | 1,218.3 |
| 单轮生产请求 P99 的中位数（ms） | 243.813 | 524.409 |
| 单轮拉取请求 P99 的中位数（ms） | 193.328 | 345.376 |
| 通过 offset 和 SHA-256 校验的消息数 | 1,711,144,960 | 885,391,360 |

混合吞吐按写入且读回的记录数计算，每条记录计一次。吞吐与 CPU 按有效负载时间加权，定时阶段的持续时间包含 Topic 创建和清理。两段长测的已确认和读回数据均通过分区、连续 offset 和批次 SHA-256 对账。Kafka 记录到 80 个批次末端超过当次 Fetch 报告水位的观测，SimdKafka 为 0。这些批次均通过最终对账。

结论适用于这个单副本、明文 TCP、未压缩和持久化配置下的负载。测试脚本见[原生协议负载生成器](distributed_kafka_bench.py)和[对比编排](compare_broker_runs.sh)。

## English

The [v1.1.1 endurance report and matched Kafka 4.4.0 comparison](results/v1.1.1-soak.md#english) includes per-round data, validation, latency outliers and resource usage.

For v1.1.1 see the [cross-host comparison](results/v1.1.1-remote.md#english), [kernel CPU, durable write latency and Fetch analysis](results/v1.1.1-analysis.md#english) and [short Kafka 4.4.0 preflight](results/v1.1.1-preflight.md#english).

The [post-release three-host study](results/remote-after-v1.1.0.md#english) includes a matched comparison with v1.1.0 and Apache Kafka 4.4.0, CPU cost per GiB, delivery latency and concurrent write failures. The release results below are historical.

### SimdKafka v1.1.0 versus v1.0.0

The release comparison used the same 8-vCPU Linux VM, .NET 10.0.11, durable writes, `acks=all`, one replica and 1 KiB uncompressed values. Four alternating loopback rounds used 32 records per batch. Median throughput rose 23.5% for eight partitions in one request, 10.0% for eight independent writers, and 16.7% for verified reads. Restart time on a synthetic 200,000-batch log fell from 1,241 to 704 ms with filesystem caching enabled. Multi-partition P95 rose from 67.8 to 76.1 ms. For 64 idle partitions, a Fetch v7 round trip shrank from 4,072 to 84 Kafka frame bytes with a 3.8% drop in zero-wait polls per second.

Two remote clients ran a total of 16 writers and four readers with 64 records per batch. Across two short tests with the order reversed, measured throughput fell from 13,268 to 10,847 records/s for produce and from 719,089 to 487,438 for cached fetch. Mixed throughput rose from 10,426 to 10,647 records/s. In the separate 75-second mixed test, throughput fell 3.2%, from 16,977 to 16,432 records/s, with higher average broker CPU usage. Results varied substantially by round. All 4,128,768 records in the remote tests reconciled by partition, offset and batch digest. Five forced process exits preserved every acknowledged batch. Physical power loss was outside this test. [Per-round data](results/v1.1.0.csv)

### Historical comparison of v1.0.0 and Apache Kafka 4.4.0

The brokers ran sequentially on the same Linux host with 8 vCPUs and approximately 7.75 GiB of RAM. Two separate load generators drove a total of 16 producer streams and 4 fetch streams. The workload used native Kafka TCP, four partitions, one replica, 1 KiB record values, uncompressed batches of 64 records, and `acks=all`. SimdKafka acknowledged after grouped durable writes. Apache Kafka 4.4.0 ran the official JVM distribution with a 1 GiB heap and `log.flush.interval.messages=1`.

| Phase | Workload | SimdKafka (records/s) | Kafka 4.4.0 (records/s) |
| --- | --- | ---: | ---: |
| Quick | Produce | 18,173 | 10,229 |
| Quick | Hot-cache fetch | 776,033 | 671,361 |
| Quick | Mixed | 23,049 | 12,588 |
| 10 minutes | Mixed | 19,765 | 11,718 |
| 24 hours | Mixed | 19,947 | 10,362 |

| 24-hour mixed workload | SimdKafka | Kafka 4.4.0 |
| --- | ---: | ---: |
| Observed duration (s) | 86,402.068 | 86,414.078 |
| Average broker CPU (cores) | 0.251 | 0.119 |
| Peak broker RSS (MiB) | 107.3 | 1,218.3 |
| Median per-round produce request P99 (ms) | 243.813 | 524.409 |
| Median per-round fetch request P99 (ms) | 193.328 | 345.376 |
| Records reconciled by offset and SHA-256 | 1,711,144,960 | 885,391,360 |

Mixed throughput counts each record once after it is written and fetched. Throughput and CPU figures are weighted by workload time. Observed stage duration also includes topic creation and cleanup. The 24-hour runs reconciled acknowledged and fetched partitions, contiguous offsets, and batch SHA-256 digests. The harness logged 80 Kafka fetch batches whose end offsets exceeded the high watermark reported in those responses, and zero for SimdKafka. All of those batches reconciled successfully.

These results apply to the measured single-replica, plaintext, uncompressed durable workload. See the [wire load generator](distributed_kafka_bench.py) and the [comparison runner](compare_broker_runs.sh).

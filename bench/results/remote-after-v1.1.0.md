# SimdKafka 跨主机性能复查

2026-12-31 · [逐轮数据](remote-after-v1.1.0.csv) · [上次发布时的结果](../PERFORMANCE.md#v110)

本次的 **优化 A** 对应 CSV 中的 `candidate`，此后继续做了[第二轮优化](v1.1.1-remote.md)。实验 B 只用于排查，未合入。相对上一发布版 v1.1.0，两组稳态结果合计，每版 8 轮，纯写吞吐提高 20.7%，混合吞吐提高 15.5%，热读吞吐基本持平。纯写平均核数与 P99 仍然偏高，热读每 GiB 的 CPU 时间增加 2.1%。旧数据中的 CPU 峰值在独立实验中部分重现，主要集中于同步前的文件写入。

[写入诊断](#写入-cpu-峰值定位) · [消息送达](#送达延迟与取舍) · [Apache Kafka 对照](#用原脚本复测并加入-apache-kafka) · [复现](#复现) · [English](#english)

三台独立 Linux 虚拟机，一台运行单副本 Broker，另两台各运行 8 个写者、2 个读者。Broker 主机有 8 个 vCPU、约 7.75 GiB 内存，使用 .NET 10.0.11。每轮用新建的 4 分区 Topic，明文 Kafka TCP，Produce v8、Fetch v5，每请求写一个分区，64 条/批，每条 value 1 KiB，无压缩。写入使用 `acks=all`，SimdKafka 保留默认同步落盘，读写都校验 CRC32C。每批核对分区、连续 offset 和 SHA-256。统计只包含负载阶段，混合场景的每条消息只计一次。

吞吐用总条数除以总耗时，平均核数用 Broker 进程总 CPU 秒除以总耗时。**CPU 秒/GiB** 按消息 value 的逻辑大小计算，适合比较处理等量数据的成本。峰值 RSS 每 50 ms 采样，含文件映射。延迟列为各轮请求 RTT 分位数的中位数。P95 读延迟含等待新消息的时间。所有结果均限于此环境，未测试 TLS、跨机房或多副本复制吞吐。

## 上次下降的原因能查到哪一步

- 旧版同一个二进制在相邻两轮各写 128 MiB，CPU 时间分别为 1.37 和 15.65 秒。短读每轮只有 0.16 至 0.39 秒，每个读者约 35 次请求，连接和线程创建、个别停顿都足以改变总吞吐。旧日志只记录进程 CPU 总量，没有按线程、内核态、磁盘与重传拆分，无法追认以前高 CPU 的唯一原因。
- 上次的跨机负载没有使用新版的多分区 Produce 或增量 Fetch 会话。重跑同一 v1.1.0 发布包、同一原脚本的纯写由 10,847 条/秒、2.166 核变成 18,921 条/秒、0.170 核。这个差额不能算作代码优化收益。
- 稳态测试中 v1.1.0 纯写时块设备忙碌约 99.5%，刷盘线程采样见 `wait_on_page_bit_common` 和 `jbd2_log_wait_commit`。v1.1.0 的 24 GiB 热读仅消耗 6.93 秒用户态 CPU 和 14.65 秒内核态 CPU，整机同期记录 5 次 TCP 重传。块设备和网络计数为主机级，无法独立归因给 Broker。
- 落盘耗时较长时，同分区的并发写者容易分成前后两组反复刷盘。用独立 `strace` 诊断进程比较 v1.1.0 与中间构建，2,048 个数据批次的写系统调用从 2,048 次 `pwrite64` 降为 517 次 `pwritev` 和 5 次 `pwrite64`，`fdatasync` 从 1,025 次降到 522 次。单次同步平均耗时从 22.45 增到 34.27 ms。跟踪过程的吞吐和 CPU 不计入表格。

## 稳态对照

预热后每轮写 131,072 条，四路消费者各自把分区从头读完 48 遍并逐遍核验，再用新 Topic 并发生产、消费 131,072 条。各版本交错运行 4 轮。线程和连接在计时前就绪。未清理操作系统页缓存。CSV 中的 `steady` 对应该组。

| 负载 | 版本 | 条/秒 | 平均核 | CPU 秒/GiB | 峰值 RSS MiB | 写 P95 ms | 读 P95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 纯写 | v1.0.0 | 18,913 | 0.186 | 10.320 | 75.3 | 159.06 | — |
| 纯写 | v1.1.0 | 19,577 | 0.189 | 10.140 | 75.0 | 161.17 | — |
| 纯写 | 优化 A | 24,078 | 0.203 | 8.860 | 75.6 | 151.36 | — |
| 热读 | v1.0.0 | 899,499 | 0.777 | 0.905 | 78.7 | — | 1.44 |
| 热读 | v1.1.0 | 904,685 | 0.776 | 0.899 | 77.6 | — | 1.47 |
| 热读 | 优化 A | 897,099 | 0.798 | 0.932 | 78.7 | — | 1.52 |
| 混合 | v1.0.0 | 20,616 | 0.283 | 14.380 | 83.9 | 152.37 | 111.12 |
| 混合 | v1.1.0 | 20,737 | 0.279 | 14.100 | 82.2 | 154.89 | 104.71 |
| 混合 | 优化 A | 21,960 | 0.242 | 11.580 | 83.3 | 163.24 | 163.04 |

优化 A 相对 v1.1.0 纯写吞吐上升 23.0%，每 GiB 的 CPU 时间减少 12.6%。平均核数上升 7.4%，因为单位时间内处理了更多消息。混合吞吐上升 5.9%，每 GiB 的 CPU 时间减少 17.9%。读取吞吐低 0.8%，每 GiB 的 CPU 时间高 3.7%。混合读请求数从 4,136 降至 2,238，Fetch P95 增加 55.7%，需要另外测量实际送达延迟。

## 送达延迟与取舍

CSV 中 `delivery` 使用相同的稳态负载，顺序为 v1.1.0、优化 A、实验 B、实验 B、优化 A、v1.1.0。每次启动后预热，再测两轮。实验 B 在 A 的基础上优先提交有读者等待的分区，并限制大响应缓冲区的额外保留量为每个 Broker 8 MiB。每版送达延迟覆盖 4,096 个可在同一客户端配对的批次，按轮统计后取中位数。所有批次都做数据校验。

| 负载 | 版本 | 条/秒 | 平均核 | CPU 秒/GiB | 峰值 RSS MiB | 写 P95 ms | 读 P95 ms | 送达 P50 / P95 / P99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 纯写 | v1.1.0 | 21,015 | 0.198 | 9.900 | 83.9 | 160.99 | — | — |
| 纯写 | 优化 A | 24,873 | 0.224 | 9.460 | 85.5 | 156.59 | — | — |
| 纯写 | 实验 B | 23,653 | 0.189 | 8.360 | 86.0 | 173.48 | — | — |
| 热读 | v1.1.0 | 888,066 | 0.745 | 0.880 | 85.8 | — | 1.48 | — |
| 热读 | 优化 A | 900,472 | 0.759 | 0.884 | 86.9 | — | 1.45 | — |
| 热读 | 实验 B | 874,972 | 0.788 | 0.944 | 87.1 | — | 1.63 | — |
| 混合 | v1.1.0 | 18,890 | 0.342 | 18.960 | 86.6 | 169.07 | 125.39 | 23.68 / 169.44 / 275.67 |
| 混合 | 优化 A | 23,770 | 0.311 | 13.700 | 87.8 | 152.77 | 146.06 | 10.73 / 152.08 / 244.74 |
| 混合 | 实验 B | 19,962 | 0.266 | 13.980 | 89.4 | 164.04 | 116.02 | 16.39 / 166.29 / 242.65 |

每个 Fetch 可以返回多个批次。优化 A 合并更多写入，每轮读取请求减少，长轮询会等更久。配对测量中，消息从开始发送到抵达消费者的 P50、P95、P99 分别缩短 54.7%、10.2%、11.2%。实验 B 的长轮询 RTT 更短，送达 P95 和读吞吐均逊于 A，未保留这项组合改动。

## 合并两个稳态对照

每版各 8 轮，累计纯写、混合各 1 GiB，热读 48 GiB。两个系列预热频率不同，原脚本短测、持续测试与跟踪结果不纳入本表。

| 负载 | 版本 | 条/秒 | 平均核 | CPU 秒/GiB | 峰值 RSS MiB | 写 P95 ms | 读 P95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 纯写 | v1.1.0 | 20,271 | 0.194 | 10.020 | 83.9 | 160.99 | — |
| 纯写 | 优化 A | 24,469 | 0.214 | 9.160 | 85.5 | 156.29 | — |
| 热读 | v1.1.0 | 896,299 | 0.760 | 0.890 | 85.8 | — | 1.48 |
| 热读 | 优化 A | 898,782 | 0.779 | 0.908 | 86.9 | — | 1.48 |
| 混合 | v1.1.0 | 19,770 | 0.312 | 16.530 | 86.6 | 165.04 | 112.52 |
| 混合 | 优化 A | 22,829 | 0.275 | 12.640 | 87.8 | 152.77 | 147.32 |

纯写吞吐上升 20.7%，平均占用核数上升 10.4%，每 GiB 的 CPU 时间下降 8.6%。写 P95 从 160.99 降到 156.29 ms，P99 从 231.88 升到 257.02 ms，最长一次从 464.97 升到 737.15 ms。热读吞吐只相差 0.3%，单位 CPU 成本反而高 2.1%，没有足够证据表明读取提速。混合吞吐上升 15.5%，单位 CPU 成本下降 23.5%。

## 用原脚本复测并加入 Apache Kafka

快速测试按 v1.1.0、Kafka、优化 A 的次序，持续混合测试按相反顺序。每次用新进程和新目录，同一批负载数据在准备阶段生成并复用。官方 Apache Kafka 4.4.0 使用单节点 KRaft，JVM 堆 1 GiB，`log.flush.interval.messages=1`，服务器日志核对了版本和配置。它是独立对照进程，两个实现均不使用 ZooKeeper。Kafka 的刷盘策略和 SimdKafka 的组提交机制不同，数据不能外推到 Kafka 的默认异步刷盘或生产集群。

### 快速测试

每版分开写读两轮、混合一轮，每轮 131,072 条。CSV 中标为 `original`，读计时包含连接建立和工作线程启动。

| 负载 | 版本 | 条/秒 | 平均核 | CPU 秒/GiB | 峰值 RSS MiB | 写 P95 ms | 读 P95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 纯写 | v1.1.0 | 18,921 | 0.170 | 9.440 | 79.3 | 158.05 | — |
| 纯写 | 优化 A | 24,499 | 0.197 | 8.440 | 78.0 | 141.49 | — |
| 纯写 | Kafka 4.4.0 | 11,090 | 0.412 | 39.000 | 454.5 | 245.61 | — |
| 热读 | v1.1.0 | 827,214 | 0.915 | 1.160 | 79.6 | — | 1.68 |
| 热读 | 优化 A | 798,732 | 1.158 | 1.520 | 78.1 | — | 1.82 |
| 热读 | Kafka 4.4.0 | 675,629 | 1.753 | 2.720 | 453.3 | — | 3.14 |
| 混合 | v1.1.0 | 20,796 | 0.298 | 15.040 | 83.8 | 168.31 | 109.40 |
| 混合 | 优化 A | 25,025 | 0.273 | 11.440 | 84.4 | 143.15 | 142.55 |
| 混合 | Kafka 4.4.0 | 9,081 | 1.404 | 162.160 | 607.8 | 291.95 | 213.00 |

Kafka 快速混合测试出现 1 个批次末尾超过该次响应高水位的样本。按原脚本统计这项差异后，所有批次均通过内容与 offset 检查。SimdKafka 的全部测试均要求批次末尾不超过响应高水位。生成 Kafka 临时集群 ID 时 Log4j 报过容器主机名解析失败，格式化、启动和各阶段均成功退出。

### 每版持续至少 75 秒

每轮 65,536 条，验证后清理测试 Topic。总持续时间包括建删 Topic 和对账，表中吞吐与核数沿用原脚本的有效读写时间。CSV 中标为 `soak`。

| 负载 | 版本 | 条/秒 | 平均核 | CPU 秒/GiB | 峰值 RSS MiB | 写 P95 ms | 读 P95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 混合 | v1.1.0 | 18,149 | 0.252 | 14.583 | 85.9 | 177.53 | 123.58 |
| 混合 | 优化 A | 22,916 | 0.247 | 11.305 | 88.9 | 164.39 | 153.56 |
| 混合 | Kafka 4.4.0 | 10,041 | 0.808 | 84.387 | 596.0 | 252.99 | 178.20 |

v1.1.0 共 76.835 秒、21 轮、1,376,256 条。优化 A 共 75.620 秒、26 轮、1,703,936 条。Kafka 共 81.530 秒、12 轮、786,432 条。优化 A 对 v1.1.0 吞吐上升 26.3%，平均核数下降 2.1%，单位 CPU 成本下降 22.5%，峰值 RSS 增加 3.0 MiB，写 P95 下降 7.4%，长轮询读 P95 上升 24.3%。这次没有重跑历史 10 分钟或 24 小时测试。

## 写入 CPU 峰值定位

单独构建两个诊断版。在同一专用线程上读取 Linux 线程 CPU 时钟，分开记录准备批次并调用 `RandomAccess.Write` 的时间、执行 `fdatasync` 的时间，再用单调时钟记录同步等待的实际时长。每轮同一进程保留之前的 Topic，各写入 128 MiB 并并发消费。与只测进程总 CPU 相比，这能区分等待、写入和同步调用的成本。[逐轮线程计时 CSV](remote-write-profile.csv) 列出具体计数，时间单位见列名。这组诊断不混入性能表。

| v1.1.0 混合轮次 | 条/秒 | 用户态 CPU 秒 | 内核态 CPU 秒 | 写入阶段 CPU 秒 | 同步阶段 CPU 秒 | 单次同步平均经过 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 第 1 轮 | 21,030 | 1.02 | 0.88 | 0.156 | 0.090 | 22.93 |
| 第 5 轮 | 13,154 | 0.75 | 13.34 | 12.385 | 0.096 | 24.22 |
| 第 6 轮 | 14,012 | 0.81 | 11.72 | 10.893 | 0.098 | 23.71 |

同一二进制第 5 轮较第 1 轮多消耗 12.46 秒内核态 CPU，写入阶段多消耗 12.23 个线程 CPU 秒，用户态 CPU 反而减少。另一次无插桩的 v1.1.0 混合测试里，刷盘工作线程的内核态用时从 0.24 跳到 2.69 秒。峰值集中在文件写入路径。同步等待限制吞吐，但等待期间通常不会消耗对应数目的 CPU 秒。在优化 A 的第 6 轮，写入阶段仍用了 4.12 秒 CPU。采样不足以进一步锁定 ext4 内部、虚拟磁盘或宿主侧的具体原因，也不能证明此前每次峰值都由同一因素引起。

随后给优化 A 分别增加单一变量。每项 9 轮，每轮新建 Topic 且保留同一进程前几轮的数据。连续跑完一个版本后再换下一个，容易受时段影响，主要用于排查。

| 诊断构建 | 条/秒 | 平均核 | 写 P95 ms | 最高单轮写入阶段 CPU 秒 |
| --- | ---: | ---: | ---: | ---: |
| 写调用串行，仍可并行同步 | 18,468 | 0.526 | 175.43 | 6.22 |
| 按 4 MiB 预分配，保留原文件长度 | 19,724 | 0.320 | 186.31 | 6.39 |
| 两个刷盘线程 | 22,765 | 0.278 | 126.45 | 1.29 |
| 优化 A，默认四个刷盘线程 | 22,204 | 0.285 | 155.06 | 1.16 |

两线程在这块虚拟盘上有延迟优势，最差一轮的 CPU 峰值没有改善。没有据此修改不同核心数、磁盘、分区数下的并发默认值。单独预分配和串行写都没有解决问题。诊断 CSV 的 `pair`、`variants`、`cache` 分别标记初始对照、上述单变量实验和后面的缓存实验。

预分配版在第 9 轮同时出现后台页回收和写入 CPU 峰值。为检查关联性，又用同一优化 A 诊断进程连续跑了 18 轮。前 9 轮保持自然缓存，随后每轮验证结束后，使用 `POSIX_FADV_DONTNEED` 仅提示回收更早轮次的测试日志页，保留刚验证的 Topic。没有更改系统缓存参数。

| 轮次 | 条/秒 | 平均核 | CPU 秒/GiB | 写 P95 ms | 最高单轮写入阶段 CPU 秒 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1–9，自然缓存 | 23,665 | 0.271 | 12.00 | 153.63 | 0.53 |
| 10–18，回收旧日志 | 21,090 | 0.240 | 11.95 | 161.60 | 1.00 |

释放旧日志页后空闲内存回升，单位 CPU 成本几乎没变，写入阶段 CPU 峰值反而更高。单次顺序测试不能证明页回收导致了峰值，未在 Broker 中加入主动清缓存行为。

## 实现和数据安全

- 单机分区写入在上次组提交耗时至少 3 ms、最近 10 ms 内还有并发写者时，允许一次 1 ms 的非忙等。预计的写者到齐就提前唤醒。首批、单写者和快速落盘不主动等待。分组上限仍为 64 批、16 MiB。Linux 用同一线程复用的向量列表向连续位置写入原始缓冲区。涉及 `LogAppendTime` 时仍逐批临时改写和恢复头部。
- 只有数据同步成功才更新可见索引和高水位，随后完成请求。重试和序号错误不会进入写向量。写入失败时将分区置为故障状态并尝试截回已提交长度。
- 单分区、无增量会话的 Fetch 等待当前分区的变化。检查快照、登记等待与发布都用索引锁，避免写入正好发生在查询与挂起之间时丢失通知。日志起点推进、删除和故障也会唤醒等待者。多分区和会话仍使用共享通知。
- CRC32C 在支持硬件指令时用三条 2,048 字节通道处理大块，再用 256 字节通道和标量处理尾部。相同虚拟机上的独立热循环每轮约 750 MiB、每块 66,152 字节，v1.1.0 用时 52.87、52.88 ms，优化 A 用时 46.63、46.74 ms。微基准只反映校验步骤。
- 本机 Release 构建与完整 Smoke 通过，新增覆盖分组内重试、跳号、重启、等待者隔离和 CRC 边界。Linux 对优化 A 在 8 路并发写入中执行 5 次 `SIGKILL`，128 个已确认批次全部恢复，另有 15 个已写入但未收到确认的批次，均可匹配已发送内容。幂等重试、消费组 offset 恢复、残尾截断、运行及重启时拒绝损坏日志均通过。
- 单路文件大小限制测试保留 6 个已确认批次。16 路并发限制测试中，一个包含 14 段的 `pwritev` 只写入 50,233 字节，后续调用返回 `EFBIG`。重启后只保留 3 个已确认批次，失败组无残留。测试不覆盖物理断电或设备虚报持久化成功。

| 构建 | SimdKafka.dll SHA-256 |
| --- | --- |
| v1.0.0 源码重建 | `862ca53d4b69cbb29fedaab487406b15cd47b930851b717acb9d18c6aba2412a` |
| v1.1.0 发布包 | `53a0953810658f4555263985a9f6b49c4e0b29fc09037dabea0634496be65b9f` |
| 优化 A | `c6af3397401ef46378f9d7f8c73a63a0d3f71c19ee7ccb725f4411fc6589e86e` |
| 实验 B | `4e9429b240ad1a30cd43932e934dff61341b8249599fcd734aee5a8fcff2fe75` |

## 复现

在专用内网的 3 台 Linux 主机使用同一份 [控制和负载脚本](../compare_remote_versions.py)、[协议与校验函数](../distributed_kafka_bench.py) 和 [二进制报文工具](../kafka_wire_bench.py)。每个构建目录应包含完整的 Release 发布文件。下面示例用 `BROKER`、`CLIENT1`、`CLIENT2` 指代 IPv4 地址，`DISK` 为对应 Linux 块设备名。按控制机、客户端 1、客户端 2 分别执行。

```bash
python3 bench/compare_remote_versions.py control --host "$BROKER" --clients "$CLIENT1" "$CLIENT2" \
  --device "$DISK" --passes 48 --builds v100 v110 candidate candidate v110 v100 \
  v110 candidate v100 v100 candidate v110 > runs.jsonl
```

```bash
python3 bench/compare_remote_versions.py work --host "$BROKER" --node 0
```

```bash
python3 bench/compare_remote_versions.py work --host "$BROKER" --node 1
```

每个独立进程的 `iteration=0` 为预热，统计时去掉。控制机的两个默认端口分别为 29166 和 29167。目录通过 `--builds` 传入，只使用可信本地构建。计时前两台客户端发送就绪信号，线程与连接已创建，计时后才交换摘要和延迟样本。送达延迟使用同一主机上的 `perf_counter_ns`，从发出 Produce 到取回包含同分区同 offset 批次的 Fetch 响应。每个客户端可对其中一半分区做这样的配对，另一半只核对内容。

原口径使用 [distributed_kafka_bench.py](../distributed_kafka_bench.py)，公共参数为 `--workers 8 --partitions 4 --records 64 --message-bytes 1024`。短测用 `--batches 128 --rounds 2 --mixed`，持续测试用 `--batches 64 --duration-seconds 75`。Apache Kafka 配置参见 [compare_broker_runs.sh](../compare_broker_runs.sh)，该脚本默认还会跑较长测试。

故障注入使用空目录，单独执行。它只对自己创建的进程施加文件大小限制和发送终止信号。

```bash
python3 bench/crash_recovery_test.py ./new-recovery-run ./candidate/SimdKafka.dll --port 29170 --rounds 5
```

## English

The selected build is **candidate A** in the [per-round CSV](remote-after-v1.1.0.csv). It retains durable acknowledgements, grouped Linux writes, per-partition wake-ups for stateless single-partition Fetch and longer CRC32C lanes. The diagnostic and experimental binaries are excluded from the performance totals.

One 8-vCPU Linux broker and two remote clients used 16 producers, 4 consumers and 4 partitions. Each batch contained 64 uncompressed 1 KiB values. With connections ready and 48 verified scans per read run, the two series total eight measured runs per load and version. Relative to v1.1.0, writes increased from 20,271 to 24,469 records/s and mixed traffic from 19,770 to 22,829. CPU seconds per GiB fell 8.6% and 23.5% respectively. Read throughput changed by +0.3% and CPU per GiB increased 2.1%. Write-only P99 increased from 232 to 257 ms. A separate same-client delivery measurement showed P95 falling from 169 to 152 ms despite longer Fetch waits.

In the original 75-second mixed workload, v1.1.0, candidate A and Apache Kafka 4.4.0 reached 18,149, 22,916 and 10,041 records/s. Kafka used a 1 GiB heap and `log.flush.interval.messages=1` on one KRaft node. These results do not predict default Kafka settings or replicated cluster performance. One Kafka quick-test batch exceeded its response watermark. Final hashes and offsets matched.

The earlier high CPU readings cannot be reconstructed exactly. A separate instrumented run reproduced CPU spikes in the write phase before `fdatasync`, predominantly in kernel time. Spikes can still occur on this volume. All 128 acknowledged batches survived five process kills. A partial vector write followed by a file-size error left only the previously acknowledged data after restart. Power loss was not simulated.

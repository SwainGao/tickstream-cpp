# Tickstream C++｜基础 L1 修复与验收 · 2026-12-20

**本地验收 PASS。** 对 5 万行合成历史成交，严格模式逐行检查的同时，单行 CPU 耗时由 122.70 降至 99.11 ns（−19.2%）。实时消息到回调的本地 P99 基本不变。真实行情和本地基准分别列示。

## 真实验收

**历史逐笔与订阅确认 PASS；实时成交 LIVE_DATA_NOT_TESTED。** 2026-12-20 12:06 UTC，Python 和 C++ 分别查询 /symbols，均返回 **SI → SIH7（COMEX 白银 2027 年 3 月，[H 为 3 月](https://www.cmegroup.com/month-codes.html)）**。映射生效时间早于取样窗口，因此 12 月 18 日的五秒窗口也可按映射归于 SIH7，非逐笔自带月份。授权预算已用 10/10，本轮结束。

近期与归档各返回相同的 4 笔成交（0.8 笔/秒），无截断，未提供 ID 或序列字段。同响应解码、两端独立查询、近期与归档的逐行比较均无差异。C++ 近期与归档请求各耗时 726.973 和 1,442.100 ms，仅各一次。周日 WS 在 1.830 秒时从 welcome 确认 SI 订阅，ticks 开启、book 关闭、非延迟；随后 23.170 秒收到 0 笔，正常关停，无法估算真实 Tick 到达时延。

新一轮只验 **COMEX SI 主力连续序列**。根据[官方符号规则](https://tick-stream.xyz/docs/symbols)，请求键是 SI，月份代码只作映射证据。即使映射时间覆盖样本，仍不能把主力序列说成独立月份合约。上轮 [SIH7 请求及 L2 拒绝](../weekend-history/README.md)已停止，旧预算 11/12 保留。

| 能力 | 官方 Python 1.1.0 → C++ 0.1.0 | 真实状态 |
|---|---|---|
| GET /symbols | symbols → get_symbols | PASS · 54 条映射一致 |
| GET /ticks · 近期成交 | ticks → get_ticks | PASS · 4 笔 |
| GET /history/ticks · 归档成交 | history.ticks → get_history_ticks | PASS · 4 笔 |
| GET /quote · 最新成交价与买卖一价快照 | quote → get_quote | PASS · 快照一致 |
| WS ticks · 握手携带 SI，单连接 | C++ StreamClient 独立验订阅 | PASS · LIVE_DATA_NOT_TESTED |
| 指定到期月 | 根符号接口不支持独立寻址 | BLOCKED |
| 逐次 BBO、历史深度 | book / history.book → on_book / get_history_book，超出 L1 | NOT_TESTED |
| 期货历史 bar | 两端没有已确认的专用方法；期权 OHLC 和实时链不能替代 | NOT_TESTED |

[固定输入](../../tools/weekend_history/plan.json)：2026-12-18 15:00:00 至 15:00:05 UTC，按左闭右开验收；命中右边界就报告，不删除。请求为 Unix 秒，行时间为整数微秒。近期页使用共同默认上限，归档 limit=100。每项先在内存中用 Python 响应回放 C++，再由 C++ 独立 GET 同参数。检查非空、计数、顺序、时间、方向、价格十进制值和 double 位模式、数量、可见 ID 与序列、截断和裁剪。无类型化成员的扩展只比原始行。差异保留从零起算的行号和字段，不保存原始行情。密度为各端点通过对拍的笔数除以 5 秒，不相加。

## 修了什么

- **SDK 读数。** 新增 `RestConfig::strict_l1_parsing = true`。一次遍历逐笔字段，拒绝缺项、类型错误、重复关键字段、错误品种和错行数，避免把损坏的行补成零值。区分报价延迟字段缺失与明确为零。默认保持兼容读法；公开结构有新增成员，应用须配套重编。
- **断线恢复。** 捕获服务器关闭码；连接占满至少冷却 45 秒，过快重连或普通握手 429 至少 60 秒。重订阅只恢复后续数据。收到 `ticks_lagged` 或断线后，由应用标记缺口，在工作线程显式调 [backfill_ticks](../../include/tickstream/tick_backfill.hpp)。按已消费的同秒有序前缀去重，保留真实的同价同量重复成交；窗口改变、前缀改变、超预算均不交付部分结果。没有自动发起补洞请求。[分页约定](https://tick-stream.xyz/docs/rest) · [连接限制](https://tick-stream.xyz/docs/limits)
- **示例与探针。** 默认只验 L1，盘口必须显式指定。区分拒订、未确认、已确认但无成交。真实探针最多运行 25 秒，仅统计确认后的 SI；保留负时差、跨日、超过 10 秒和缺时间戳计数。表观时延为本机 UTC 减交易所 tsu，含时钟误差；分发延迟用同机单调时钟。无新成交不报实时通过；启动到确认不是 RTT。

## 本地测试与性能

Release、ASan+UBSan、TSan 各 **161/161 PASS**。Python 驱动契约 **5/5 PASS**。独立安装包回环通过 5 组 REST（含仅合成的盘口）、17 项负对照和 8 种 WS 情形。包括 401/403/429、超时、空页、错符号、末行大整数差异、拒绝第 11 次、旧成交与负时差。回环行情不作真实样本。

| 指标 | 本轮修改前工作树 | 兼容模式 | 严格模式 |
|---|---:|---:|---:|
| 历史 100 行，CPU ns/行 | 119.33 | 113.23 | 97.09 |
| 历史 50,000 行，CPU ns/行 | 122.70 | 116.35 | 99.11 |
| 历史 50,000 行，百万行/s | 8.15 | 8.59 | 10.09 |

[五轮数据](performance.csv)：Release，固定逻辑核 2，前后交替取中位数，包含模拟传输返回的正文复制与解析，不含网络。基线为本轮起点的已优化工作树，**不是裸 e7b5cd1**。同一历史基准在旧库移除新增开关和严格组。基准受调频和调度影响：WS 本地 Tick 到回调 P50 109→109 ns、P99 128→129 ns；单独解析 P99 99→102 ns、P99.9 143→161 ns，未观察到实时路径提速。另用 50,000 行分配探针，两种模式各 17 次普通 C++ new/new[]、累计 48,278,597 B，非峰值或常驻内存；没有引入新的全局对象池。

## 复跑

需已构建的 Release SDK、Tornado 和干净的官方 Python SDK 1.1.0 源码（放在 `ref/tickstream-python`，修订见 [plan.json](../../tools/weekend_history/plan.json)）。工具目录中的 ticks、book、quote JSON 为合成回环夹具。仓库根目录运行，默认不访问行情服务：

```sh
python3 -I -B tools/weekend_history/run.py
```

另可运行 `python3 -I -B tools/weekend_history/test_l1.py` 检查驱动；`taskset -c 2 build/benchmarks/tickstream_l1_bench --benchmark_min_time=0.18s` 复测当前版本。

本轮 `--live` 已结束，请勿重跑，密钥只从环境读取。四组 REST 各 2 次，WS 握手与订阅分计 2 次；单并发，不重试、不重定向、不自动翻页，401/403/429 即停。先扣账再请求，独立账本 `build-l1-smoke/attempts-l1-si-20261220` 不重置。

# 周末历史行情对拍｜2026-12-20

> **首轮历史记录，已停止。** 下文保留当时请求与判定，脚本现已切换至[独立 L1 复验](../l1/README.md)。按[官方符号规则](https://tick-stream.xyz/docs/symbols)，SIH7 是映射信息，不能按月份寻址。此前空窗不能说明 SI 无成交；基础 L1 的盘口拒绝也不是 SDK 故障。以下旧计数及旧 CLI 只描述首轮。

**BTC 和 MBT 订阅确认均 PASS，真实 Tick 延迟仍为 LIVE_DATA_NOT_TESTED。** 两次订阅串行进行，各自确认后的短窗都收到 0 笔，无法计算行情到达延迟或 SDK 分发延迟。两次均未发生断线、重连、错误帧或解析错误，均已正常关停。

| UTC 时间、品种 | 启动至建连 | 启动至确认 | 确认后观察 | Tick | 观测密度 |
|---|---:|---:|---:|---:|---:|
| 11:36 · MBT 微型比特币 | 1,598.057 ms | 1,830.163 ms | 23.169836 s | 0 | 0 笔/s |
| 11:40 · BTC 比特币 | 1,492.091 ms | 1,492.133 ms | 23.507866 s | 0 | 0 笔/s |

两次有效观察合计 46.677702 秒。启动至确认包括建连，两个时间不可相加。BTC 两个本地回调只差 42 微秒，不能解释为网络往返时间。这些短窗不能区分市场静默与上游未推送，也不能外推周日全天成交量。

**白银历史验收未通过。** 真实符号映射 SI → SIH7 两端一致。近期逐笔 HTTP 400，归档逐笔 HTTP 200 但为空，归档 L2 HTTP 403 `plan_required`。三个接口都在官方 Python 请求阶段停止，未得到可供 C++ 逐行比对的真实行情。固定月份无法独立寻址；新的根符号复验单独记录。

| 真实请求 | 结果 | 耗时 | 解释 |
|---|---|---:|---|
| Python GET /v1/symbols | PASS · 200 | 1,580.068 ms | 54 个期货映射 |
| C++ GET /v1/symbols | PASS · 200 | 1,495.484 ms | 同响应回放和独立响应逐行差异均为 0 |
| Python GET /v1/ticks · SIH7 | FAIL · 400 | 2,719.997 ms | 原报告未留错误码。单凭 400 不能判定是代码、窗口还是其他参数问题。未继续调用 C++ 近期接口。 |
| C++ WS · MBT | 连接 PASS，订阅 FAIL | 1,592.228 ms | 首轮，收到 welcome，但没有订阅确认。该轮没有有效统计窗口。 |
| C++ WS · MBT 复验 | 订阅 PASS，LIVE_DATA_NOT_TESTED | 1,598.057 ms | 仅为建连时间，含 TLS 和升级；握手指定 symbols 后确认，正常关停。 |
| Python GET /v1/history/ticks · SIH7 | BLOCKED · 200 | 1,492.332 ms | count=0，未截断、未裁剪；两端非空门槛未满足，未发 C++ 请求。 |
| C++ WS · BTC | 订阅 PASS，LIVE_DATA_NOT_TESTED | 1,492.091 ms | 握手指定 BTC，收到确认，正常关停。 |
| Python GET /v1/history/book · SIH7 | BLOCKED · 403 | 959.078 ms | `plan_required`。收到后停止，未再发请求。 |

每端各一次符号查询，都是新连接，耗时之差不足以判断 SDK 性能。以上响应不能区分窗口确实无成交和归档不覆盖该合约；未把连续根符号换作固定合约。

**离线 PASS。** Python 和安装后独立链接的 C++ 消费者分别通过本机 HTTP 回环，另用同一份原始字节回放。54 个期货映射、近期逐笔 3 行、归档逐笔 3 行、归档 L2 3 行均无行差异。成交和盘口为合成样本。REST / curl 回归 44/44 通过。

[固定输入](../../tools/weekend_history/plan.json) · [候选文件清单](candidate.txt) · [对拍入口](../../tools/weekend_history/run.py) · [C++ 消费者](../../tools/weekend_history/consumer.cpp)

## 调用矩阵

依据固定版[官方 Python SDK 随版文档与权限表](https://github.com/Alx90s/tickstream-python/blob/1cd74c2ee7a4b9cd11a9c503d49ba029ee27f0ee/README.md)、[对应实现](https://github.com/Alx90s/tickstream-python/blob/1cd74c2ee7a4b9cd11a9c503d49ba029ee27f0ee/tickstream/__init__.py)、[C++ REST 声明](../../include/tickstream/rest_client.hpp)和[流式声明](../../include/tickstream/stream_client.hpp)。在线文档站本次未能独立核实；权限列是随版要求。用户确认已有归档权限，但本次服务端未放行历史 L2。下表 REST 路径均以 `/v1` 开头。

| 用途 | 官方 Python 1.1.0 | C++ 0.1.0 | 范围、权限 | 本次真实状态 |
|---|---|---|---|---|
| 根符号→固定合约 | `symbols()` | `get_symbols()` | GET `/symbols`，included | PASS |
| 近期历史逐笔 | `ticks()` | `get_ticks(TickQuery)` | GET `/ticks`，included，近七天；省略 start 仅一小时 | FAIL · 400 |
| 深度历史逐笔 | `history.ticks()` | `get_history_ticks(HistoryQuery)` | GET `/history/ticks`，data:nq-ticks | BLOCKED · 空窗 |
| 历史 L2 | `history.book()` | `get_history_book(BookHistoryQuery)` | GET `/history/book`，data:nq-ticks；不传 C++ 独有的 levels | BLOCKED · 403 plan_required |
| 独立历史 BBO、期货 bar | 未提供 | 未提供专用方法 | 未找到双方共同的官方入口，不构造路由 | NOT_TESTED |
| 历史逐笔委托 L3 | 无对应方法 | `get_l3(L3Query)` | C++ GET `/l3`，不等同于 L2 | NOT_TESTED |
| 期权历史 | `options.ohlc()`；`history.options()` | `get_option_rows(OptionRequest::Ohlc, …)`；后者无对应专用方法 | 期权 OHLC 和旧链归档，不是白银期货 bar | NOT_TESTED |
| 当前报价、实时期权链 | `quote()`；`options.chain()` | `get_quote()`；`get_live_option_chain()` | REST 快照 `/quote`、`/options`，不是历史 | NOT_TESTED |
| 周日实时成交 | `stream(..., channel="ticks")` | `subscribe(Channel::Ticks, …)`、`on_tick` | WebSocket，无录制 | 复验订阅 PASS · LIVE_DATA_NOT_TESTED |
| 实时 BBO、盘口 | `stream(..., channel="book")` | `on_bbo`、`on_book` | WebSocket，未订阅 | NOT_TESTED |

## 周日订阅方式

[CME 交易时间说明](https://www.cmegroup.com/education/lessons/24-7-crypto-trading-overview)确认加密货币期货支持周日交易，周末成交的清算交易日可以是下一工作日。按实际 UTC 成交时间判定。交易所开放不保证 Tickstream 的上游或该账户有周日数据。

[订阅探针](../../tools/weekend_history/sunday.cpp)复用两次真实符号查询的结果，只选择 CME 且 subscribed、streaming 均为真的一个根符号。优先顺序：微型比特币 MBT、比特币 BTC、以太币 ETH、微型以太币 MET。四者均出现在本次真实清单中；首轮和复验选择 MBT，最后一轮选择 BTC。根符号只用于实时订阅，不替代白银历史固定合约。

- C++ 默认路径是 `/v1/stream`，官方 Python、Rust 的 WS_BASE 均为 `wss://stream.tick-stream.xyz/v1`。探针显式指定后者。首轮连接后再发订阅帧，未确认。复验改为与官方 SDK 一致的握手查询参数 `symbols=MBT` 或 `symbols=BTC`，由 welcome.subscribed 或匹配的订阅确认帧判定；不再额外发订阅帧。不改库默认路径或通用订阅逻辑。
- UTC 周日每轮只连接一次，最多等 25 秒。记录连接、welcome、匹配的订阅确认和关停；另验同品种、非延迟、当日且回调时间减交易所时间在 −1 至 +10 秒内的有效成交。若只有确认或旧数据，标记 LIVE_DATA_NOT_TESTED。结果不含行情内容。
- 本机 WebSocket 复验回环 **4/4 PASS**（Tornado 6.5.4）：连续收到 3 条合成成交并等到窗口结束、将昨日成交排除在新成交之外、识别拒订、收到未确认成交仍拒绝计算密度。

## 延迟和 Tick 密度怎么看

只在订阅确认后计算密度。只看结果的 `real` 和 `websocket`；`offline` 中时间戳和发送频率来自本机合成测试。

| 字段 | 计量口径 |
|---|---|
| `transport_us`、`ticks_per_s` | 成功的 REST 请求从发起至读完响应的微秒数；历史密度只用通过对拍的单页成交数除以 5 秒，近期和归档不相加。 |
| `connect_us`、`ready_us`、`first_tick_us` | 启动到连接、启动到 welcome 和订阅确认均收到、确认后等待首笔有效新成交，单位微秒。 |
| `received_per_s`、`fresh_per_s` | 匹配品种的 Tick 总数、新成交数分别除以订阅就绪至 25 秒截止点的实际秒数（`observed_us` ÷ 10⁶）。包括静默时间，不在首笔后停止。未确认订阅不计算密度。 |
| `exchange_age_us` | 有效新成交的本机回调 UTC 减交易所 tsu，含上游处理、传输和时钟偏差；保留容差内负值，不等于纯网络耗时。 |
| `dispatch_ns` | 同批有效新成交从 SDK 收到 WS 消息、解析前打点至进入回调的单调时钟差，单位纳秒；批内后续行含排队时间。 |

两组延迟给出样本数、最小值、P50、最大值；按最近秩计算，满 20 笔才列 P95，满 100 笔才列 P99。延迟行情、过旧及不合规的成交不进入新成交延迟分布。短窗只代表当次观察。

## 固定条件与通过规则

- 首轮真实符号清单和当时的离线样本都给出了 **SIH7**。当前[离线样本](../../tests/fixtures/symbols.json)已替换为 3 条人工合成的期货映射，仍覆盖该代码，不代表真实权限或现行映射；表格中的 54 行是当时实验记录，并非当前夹具数量。真实运行要求两份期货清单一致，唯一的 COMEX/SI 行已被上游订阅、有明确月份代码，且若有 contractSince 不晚于窗口。subscribed、streaming 不是账号授权证明。随后只发该固定代码，必须由返回数据确认；不接受仅回显 SI，不切换到 SIL 或连续合约。固定代码能否返回有效逐笔仍待实证。
- 候选窗：周五 **2026-12-18 15:00:00 至 15:00:05 UTC**（Unix 秒 1797606000 至 1797606005）。真实成交待确认，不扫其他窗口。行时间按微秒整数检查，逐笔依据官方说明，L2 依据 C++ 的 ts_us。左闭右开是本次检查约定；文档未证明右端语义，若命中右端则暂停核实，不丢行。近期请求显式给起止、不传 limit；归档每项 limit=100，单页，要求 count 与非空数组等长、truncated=false、无裁剪及后续页指示。
- 每项先由 Python 发 GET，以原始响应在内存中回放给 C++，再由 C++ 经 SDK curl 独立发相同 GET。各自核对实际方法、路径、参数、状态和解码；再按原顺序比较全部原始行和窗口元数据。检查类型、合约、时间、方向、价格、尺寸、档位、标志以及存在的 ID 和序列。C++ 未类型化的扩展只比原始 JSON。整数不经过浮点，价格的十进制值和两端 double 位模式分别核对。两次响应若不同，保留各自完成时间、可用 Date/ETag/Last-Modified、snapshot_until、差异行下标（从 0 开始）和字段，不排序、不覆盖。
- 17 项负对照 **PASS**：400、401、403、429、503、无效 JSON、超时（状态 0）、空记录、截断、裁剪、计数不符、根符号替代、右端点、末行改动、无固定合约、映射歧义、拒绝第 13 次。末行注入差异准确定位到下标 2 的 price、seq；样本含大于 2⁵³ 的整数。回环 200 不计入真实验收。

## 本轮已停止，离线复跑入口

预算累计 **11/12**：首轮 5 次，第二次完整运行因余额不足未发请求，`--resume` 与 `--finish` 各 3 次。握手和订阅合并时仍按 2 个预算单位计入。复验复用了符号映射及原始窗口，`reused` 记录不重复计数。收到 403 后不使用剩余预算。不要重复运行真实命令或清空计数文件。

目前的入口运行新版 [L1 离线回归](../l1/README.md#复跑)，不复跑首轮真实请求。下述预算与文件仅为历史记录：

```bash
python3 -I -B tools/weekend_history/run.py
```

单进程锁、串行、无自动重试/翻页/重定向，仅向官方 HTTPS 和 WSS 主机发送凭据。请求前在 `build-weekend/attempts-20261220` 累计扣减本轮 12 次预算，不重置；超时也计入。401、403、429 随即停止，403 且错误码以 `_required` 结尾才分类为缺套餐。原始响应不落盘，脱敏结果写入新 `build-weekend/{offline,live}-*.json`。退出码 0 为所选验收通过，1 为 FAIL，2 为 BLOCKED。

## 候选身份

- C++ 基线 `e7b5cd12c6b91382bb6c9269aa7356390fef1c61` **加原工作树 25 个已修改、4 个未跟踪文件**。本机 `build-weekend/frozen/` 留有候选源文件、原 diff 和静态库副本。运行前比对源码、头文件、CMake 和实际库；由现有 build 安装至独立前缀，不重编 SDK。
- SDK C++ 0.1.0，官方 Python SDK 1.1.0，修订 `1cd74c2ee7a4b9cd11a9c503d49ba029ee27f0ee`。逐请求结果及构建记录仅在本地保存。
- 本轮回归：`ctest --test-dir build -R 'RestClient|CurlTransport' --output-on-failure`。上一轮[性能报告](../PERFORMANCE.md)为本地基准，与真实网络或实时录制验收分开。

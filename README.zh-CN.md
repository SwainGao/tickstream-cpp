# tickstream-cpp

[English](README.md) | [简体中文](README.zh-CN.md)

![C++20](https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus&logoColor=white) ![License: MIT](https://img.shields.io/badge/License-MIT-2E7D32) [![CI](https://github.com/SwainGao/tickstream-cpp/actions/workflows/ci.yml/badge.svg)](https://github.com/SwainGao/tickstream-cpp/actions/workflows/ci.yml)

**非官方声明：** `tickstream-cpp` 是独立的非官方开源项目，与 Tickstream 不存在关联，也未获得其认可或赞助。“Tickstream”商标属于其各自权利人。

**商业与合规风险：** 使用本客户端和 Tickstream 服务涉及商业、运行及合规风险。使用前应自行审慎评估 [Tickstream 服务条款](https://tick-stream.xyz/terms)、交易所和数据商规则、订阅身份、使用范围与再分发限制，并使用自己的有效凭据和订阅。服务中断、行情延迟或错误及软件缺陷可能导致财务损失；用户须自行判断服务和客户端是否适合其用途。

基于 C++20 的 Tickstream 行情客户端，提供 REST 查询、WebSocket 事件、可选混合行情和有界线程间交接。接口和服务能力受订阅权限约束。

## 组件与数据流

| 组件 | 用途 | 使用边界 |
| --- | --- | --- |
| `StreamClient` | 接收 WebSocket 事件并管理重连 | 重订阅不会自动补回缺失成交 |
| `RestClient` | 查询报价、符号与历史数据 | 报价是快照；接口受账户权限约束 |
| `HybridClient` | 合并逐笔流和采样报价 | `ready()` 要求数据新鲜且没有已知缺口 |
| `TickQueue` / `SpscRing` | 有界的单生产者、单消费者交接 | 队列满必须标记缺口，不能覆盖旧数据 |
| 历史补洞 | 显式恢复已结束的时间区间 | 调用方负责提交前缀和错误处理 |

```mermaid
flowchart LR
    TS[Tickstream API] -->|WebSocket 事件| WS[StreamClient]
    TS -->|REST 快照和历史| REST[RestClient]
    WS --> PARSE[行情解析]
    PARSE --> CALLBACK[事件回调]
    CALLBACK -->|可选| Q[TickQueue / SPSC]
    Q --> STRATEGY[消费线程]
    PARSE --> HYBRID[HybridClient]
    REST --> HYBRID
    HYBRID -->|检查新鲜度及缺口| STATE[MarketState]
    REST --> BACKFILL[显式历史补洞]
```

队列是可选路径；混合客户端使用独立串行报价线程。REST 买卖价是采样快照，不含买卖量，不能用来重建每笔成交时的盘口。

## 快速开始

### 构建并运行离线测试

需要 C++20 编译器、CMake 3.24 或更新版本、Ninja、Threads、Boost 1.81 或更新版本、OpenSSL 和 libcurl。默认构建通过 FetchContent 获取 simdjson、GoogleTest 和 Google Benchmark。

```sh
cmake -S . -B build -G Ninja
cmake --build build -j
ctest --test-dir build --output-on-failure
```

也可以使用 `cmake --preset release && cmake --build --preset release`。`asan`、`tsan` 预设及组件开关见 [CMakePresets.json](CMakePresets.json) 和[英文构建说明](README.md#build)。测试使用合成夹具与本机回环，不需要行情凭据。`tools/verify.sh hybrid` 还运行混合行情回环和百万笔合成压力测试。

### 安装到消费项目

```sh
cmake --install build --prefix /path/to/prefix
```

在消费项目的 `CMakeLists.txt` 中：

```cmake
find_package(tickstream 0.1 CONFIG REQUIRED)
target_link_libraries(app PRIVATE tickstream::tickstream)
```

配置消费项目时通过 `-DCMAKE_PREFIX_PATH=/path/to/prefix` 指向安装目录。默认 FetchContent 模式将 simdjson 的合并源编译进静态库；若消费项目需链接自己的 simdjson 版本，参见[英文安装说明](README.md#consuming-the-installed-package)。

### 混合行情示例

以下代码片段放在负责会话生命周期的应用中；需同时启用 REST 和 Stream，并通过安全渠道在进程环境设置 `TICKSTREAM_API_KEY`。不要把密钥写入源码、命令参数或日志。

```cpp
#include <chrono>
#include <tickstream/hybrid_client.hpp>

tickstream::HybridConfig config;
config.symbol = "SI";
config.rest.timeout = std::chrono::seconds(5);
tickstream::HybridClient feed(config);
if (!feed.start()) return 1;

// 在消费循环中读取；start() 是异步的，刚启动不一定就绪。
const auto state = feed.snapshot();
if (state.ready()) {
  // state.trade.price 来自 WebSocket；state.quote 是采样快照。
}
// 在所有者线程关停并等待回收。
feed.stop();
```

`SI` 是连续序列的根符号，查询时的月份映射不等于逐笔独立月合约标识。混合会话默认在订阅确认后串行查询报价，每次响应后至少等待 1 秒；成交和报价新鲜度独立检查。断线、上游滞后或队列溢出后须核对缺口，再建立新会话，不能拿旧报价补足缺失成交。完整生命周期、错误处理和 `try_ready_snapshot()` 见[英文示例](README.md#hybrid-l1-streaming-trades-with-a-sampled-spread)及[混合行情报告](docs/l1/HYBRID.zh-CN.md)。

## 连接复用与预热

- 尽可能保留一个 `RestClient`；若会话必须反复新建，可以让兼容配置共享 `RestConnectionPool`。连接池只共享底层传输，不共享 WebSocket 订阅、报价或缺口状态，也不发后台请求。服务端仍可能关闭空闲连接。
- 连接池按解析后的凭据、基础 URL、CA、超时、响应上限及连接策略绑定；不匹配的配置使用独立传输。轮换凭据或信任配置时，释放旧池和旧客户端。[英文连接池示例](README.md#avoid-repeated-rest-handshakes)
- 若启动流程本来就要查期货映射，可以在所有者线程 `start()` 前调用一次 `feed.prepare()`，替代单独的 `get_symbols()`；它会同步发一次认证 GET，失败会阻止该会话启动。并非每次启动都必须预热。[英文预热示例](README.md#warm-the-first-quote-with-an-existing-contract-lookup)
- `RestConfig::protocol` 默认自动协商。受控测试时可指定 HTTP/1.1、HTTP/2 或严格 HTTP/3；实际协议以传输结果为准。HTTP/3 需要支持它的 libcurl 和 HTTPS，不能假设每台机器都可用。

## 线程、队列与恢复

`StreamClient` 的处理器在 I/O 线程运行，必须尽快返回；回调持有的字符串和 span 需要在返回前复制。回调可以请求 `stop()`，由所有者线程再次调用以完成回收。`HybridClient` 的成交和报价处理器运行在不同线程，可能并发；会话由所有者线程启动和销毁，停止后的实例不可重用。

`TickQueue` 将成交字段复制到预分配槽位，供一个生产者和一个消费者使用，不创建线程，也不保留原始 JSON。队列满或字段超长时拒绝并锁存缺口，不会截断或覆盖旧记录。消费者即使在队列为空时也要检查缺口；发现缺口后停止使用受影响流，核对缺失区间并启动新队列。见[英文接入示例](README.md#choosing-a-tick-delivery-path)。

`tickstream::backfill_ticks()` 是显式 REST 工作，在独立线程按页查询已结束的 UTC 区间，调用方提供第一秒已经处理的完整有序前缀；只有成功时才提交结果。不要假定重连已经补回缺失行情。具体参数和边界见[英文补洞说明](README.md#futures-l1-snapshots-ticks-and-gaps)。

## 性能与验收

| 验证层次 | 入口或证据 | 含义 |
| --- | --- | --- |
| 离线功能 | `tools/verify.sh hybrid` | Release、混合回环及百万笔合成压力测试 |
| 交接路径 | `tools/verify.sh dispatch --smoke` | 安装包的加密 WebSocket 回环，不调用真实 API |
| 双机探针 | `tools/verify.sh pair` | 本地合成数据与负对照，不代表真实双机成交 |
| 基准与尾延迟 | [性能记录](docs/PERFORMANCE.md)、[尾延迟分析](docs/l1/TAIL.zh-CN.md) | 记录测量起止点、负载、CPU 成本和未解决的尾部风险 |
| 真实接口 | [L1 验收记录](docs/l1/README.md) | 区分历史对拍、订阅确认与真实实时成交状态 |

忙轮询只在本地持续检查 I/O 或队列，不会额外向服务端发请求，但会占用 CPU。短回调优先直接处理；策略计算可能阻塞收包时可评估有界 SPSC。共享机器不要假定绑核等于独占；见[交付路径对照](docs/l1/DISPATCH.zh-CN.md)及[低延迟开发指南](docs/LOW_LATENCY_GUIDE.zh-CN.md)。本机回环结果不等同公网延迟，也不保证不丢行情或最坏延迟上界。

## 更多文档

- [英文完整接入说明](README.md)：连接复用、预热、补洞、回调生命周期和 SPSC 用法。
- [项目审阅报告](docs/REVIEW.zh-CN.md)与[低延迟开发指南](docs/LOW_LATENCY_GUIDE.zh-CN.md)。
- [头文件](include/tickstream/)、[示例](examples/)和[测试](tests/)。

## 许可证与参考

本项目采用 [MIT 许可证](LICENSE)。接口设计及兼容性工作参考了官方 [Python SDK](https://github.com/Alx90s/tickstream-python/tree/1cd74c2ee7a4b9cd11a9c503d49ba029ee27f0ee) 和 [Rust SDK](https://github.com/Alx90s/tickstream-rust/tree/498e01b723d7774c386f1bc765b5dac8ecec879c)；其 MIT 版权和许可文本见[第三方声明](THIRD_PARTY_NOTICES.md)。软件许可证不授予行情再分发权，使用数据时应遵守适用的服务、交易所和数据商条款。

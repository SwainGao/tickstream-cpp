# SI 行情延迟：协议、线路和策略读取 · 2026-12-20

**推荐保留自动协商，复用连接，策略线程只读就绪快照。** 两端都实测收到了 HTTP/3 报价，但它没有稳定胜过 HTTP/2。没有依据把系统全量切到 HTTP/3，也没有依据为实时成交搬迁服务器。

## 1. 两地入口和协议：真实报价 PASS

2026-12-20 14:19:17–14:19:46 UTC。每格是**一次**完整 SDK 调用，单位 ms，包含报价解码。冷、热分别为同一客户端的第一次和第二次 GET。每种协议单独创建客户端，第二次都确认没有新建连接。

| 策略 → 实际协议 | 本机冷 | 本机热 | 远端冷 | 远端热 |
|---|---:|---:|---:|---:|
| Automatic → HTTP/2 | 940.75 | 369.77 | 777.74 | 320.60 |
| Http11 → HTTP/1.1 | 742.65 | 1,082.20 | 615.73 | 312.84 |
| Http3Only → HTTP/3 | 1,027.91 | 363.38 | 477.44 | 319.52 |

- **入口**：两端均直连 `https://api.tick-stream.xyz/v1/quote?symbol=SI`，实验固定 IPv4，不固定 IP。两端响应的 Cloudflare 节点不完全相同。[响应头后缀](https://developers.cloudflare.com/fundamentals/reference/http-headers/#cf-ray)描述处理请求的节点，不能据此定位行情源站或推断 WS 线路。未测第三地、远端到下游的转发。
- **差异**：远端冷请求 H3 比 H2 少 300.30 ms，其中 DNS 差 146.11 ms。默认协商总是先测，DNS 缓存、节点和时间都可能影响比较。热请求只差 1.08 ms。本机 H3 冷请求多 87.16 ms。没有样本支持长期均值或尾分位结论。
- **异常**：本机 HTTP/1.1 热请求在 366.72 ms 收到首字节，之后 libcurl 还用了 715.41 ms，SDK 调用超出传输计时的部分只有 77 µs。此次慢在首字节之后、传输结束之前，不是重复握手；没有证据进一步归因于丢包或服务端。
- **验收**：本机和经跳板启动的远端临时进程使用相同 Release ELF，基线 `289efc9` 加本阶段候选改动。目标机核对主机身份及 ELF，独立取凭据、建立连接并以单调时钟计时。跳板不拉行情。两端正常退出，目标临时目录已移除。
- **预算**：先各一次无凭据 QUIC 协商，证书和 h3 ALPN 均通过。随后共 12/12 次只读 GET，逐次串行，间隔至少 1.05 秒，不重试。全部 200、无重定向、严格解码、根符号与报价时间字段有效且买卖价通过检查；6/6 热请求复用。SDK 事件与 libcurl 的协议、连接数、首字节和传输计时交叉核对。只保留诊断结果，不保存响应正文。周日报价不作为新鲜行情，也不验指定月份。

## 2. 选择协议及复验 HTTP/3

```cpp
tickstream::RestConfig config;
// 默认 Automatic；仅在确认客户端和网络均支持 H3 时显式启用：
config.protocol = tickstream::RestProtocol::Http3Only;
config.on_transfer = [](const tickstream::RestTransfer& t) {
  // http_version 为实际响应版本：10 / 11 / 20 / 30，未知为 0。
  // transport_ok 与 HTTP 状态、报价解析成功是三件事。
};
```

`Http2Tls` 允许协商回落；`Http3Only` 只用 HTTPS，不回落。不同策略不共享连接。按 [libcurl 的协议选项](https://curl.se/libcurl/c/CURLOPT_HTTP_VERSION.html)，H3-only 需要 7.88+ 和 HTTP/3 支持。运行库不支持时 SDK 发送前返回 Config；网络不通则可能超时。新 QUIC 连接不把握手拆成 TCP/TLS，两项记 -1；确认复用时三项建连开销记 0。

本机及远端系统 libcurl 8.18.0 都没有 HTTP/3。此次用 Ubuntu 同版本补丁源码、OpenSSL 3.5.5、nghttp2 1.68.0、ngtcp2 1.16.0、nghttp3 1.12.0，在用户构建目录静态链接测试程序，没有替换系统库。隔离版 curl 8.18 的 CMake 静态包导出漏掉 OpenSSL 适配库，导致独立链接报 `ngtcp2_crypto_ossl_init` 未定义。只在隔离源码的 `CMake/curl-config.in.cmake` 中对 `OPENSSL_QUIC_API2` 分支使用 `find_dependency(NGTCP2 COMPONENTS ossl)`，重新安装后独立消费通过；不改运行时协议逻辑。

当前工作区可用 `bash build-edge/h3/check` 离线复验（使用隔离的 aioquic 和安装包，脚本只在本机构建目录）。其他环境使用下列命令，需要支持 H3 的 libcurl 及其依赖前缀、Python aioquic 和 openssl。换机需替换前缀，SDK 与消费端均须匹配头文件和实际链接库。

```bash
tools/verify.sh edge
cmake -S tools/http3 -B build-h3-check -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH="$PWD/build-ws-latency/prefix;$PWD/build-edge/h3/prefix;$PWD/build-edge/h3/deps/usr"
cmake --build build-h3-check
python3 -I -B tools/http3/loopback.py build-h3-check/ts_h3_loopback
```

## 3. 策略线程：离线压力 PASS

[用法](../../README.md#hybrid-l1-streaming-trades-with-a-sampled-spread)：`feed.try_ready_snapshot()` 只尝试拿一次状态锁。繁忙、未就绪、陈旧、延迟源、缺口、溢出或关停则跳过；不自旋、不回退到旧值。原有后台报价线程负责等待 REST。每笔成交都要处理时使用回调，不要依赖抽样快照。

[五轮数据](edge-strategy.csv)：每轮 100 万笔有序合成成交、50 次模拟报价、4 个读取线程，每次读后休眠 100 µs。逐笔校验价格、大小、方向、时间和顺序。首个报价响应至少延后 50 ms，在此之前仍处理了 9,983–14,258 笔。另有回环测试扣住第二笔报价，验证新成交可以配合仍有效的旧报价；旧报价过期后立即拒绝，收到新报价才恢复。

- 共 472,069 次尝试，443,221 次就绪（93.89%），28,848 次返回空。空值包括启动等待、状态门限和锁竞争，不能解读为漏收成交。压力测试放宽新鲜度到 120 秒以隔离合成时钟，生产默认仍为 3 秒。
- **全部尝试**的每轮分位数中位数：P50 **178 ns**、P95 **409 ns**、P99 **752 ns**；五轮最大 **37,191 ns**。计时含两次取时，不含 REST、等待新鲜数据或策略计算。不能用这些数除以公网耗时宣称端到端加速。

## 4. 开市逐笔：工具 PASS，真实延迟 NOT_TESTED

`tools/verify.sh edge` 只做离线检查。确认额度、账户、时钟和[交易时段](https://www.cmegroup.com/markets/metals/precious/silver/specs)后才显式运行：

```bash
python3 -I -B tools/ws_latency/run.py --live --keyring
```

按常规周表检查芝加哥时间，不含特殊休市日。先跑回环，再通过本机 Secret Service 读取凭据；不带 `--keyring` 时用指定环境变量。按 UTC 日期在本构建目录预留一次，不自动重试。固定 `wss://stream.tick-stream.xyz/v1` 的 SI 根订阅，握手与订阅预算两次，不查 REST。6 秒确认期限，确认后 30 秒或 10,000 笔先到即停，进程上限 45 秒。只保存聚合结果到 `build-ws-latency/si-日期/summary.json`。

确认后零成交为 NO_DATA；拒订、连接中断、缺口信号、过期或未来时间分别报告。启动至确认、成交密度、完整 WS 消息可读至逐笔回调、源时间至回调表观年龄分开统计。批次内后续成交含前面回调时间。P95、P99、P99.9 分别至少需 200、1,000、10,000 个样本。无可靠成交 ID 或序号，不把同时间戳当重复成交，也不声称能检出所有缺口。未测重连、两地同笔先后、时钟不确定性及交易所单程延迟。

**本轮回归**：普通 libcurl 下 Release、ASan+UBSan、TSan 各 230/230；三套安装包各通过混合 6/6 和 WS 15/15 场景。H3 版 REST-only 128 通过、1 项“库不支持 H3”按条件跳过；普通库覆盖该项。独立 H3 回环以临时证书验证两次严格报价复用一个 QUIC 连接。

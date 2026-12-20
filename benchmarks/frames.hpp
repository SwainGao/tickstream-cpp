#pragma once

#include <charconv>
#include <string>

namespace bench_frames {

inline const std::string kTick =
    R"({"type":"tick","symbol":"ES","price":5283.25,"size":3,"side":"buy","exch":"CME","ts":1749556800,"tsu":1749556800412000})";
inline const std::string kBbo =
    R"({"type":"bbo","symbol":"ES","bid":5283.00,"ask":5283.25,"bid_size":12,"ask_size":8,"ts":1749556800,"tsu":1749556800412000})";
inline const std::string kL3 =
    R"({"type":"l3","symbol":"NQ","contract":"NQZ6","order_id":"7412998336104","action":"new","side":"bid","price":23481.25,"size":3,"priority":110934567812,"seq":0,"ord":1789775234000188,"snap":false,"snap_i":0,"snap_rows":0,"inferred":false,"ts":1753900800,"ns":412903771})";

// Exercise both fixed-width decimals and feeds omitting trailing zeros.
inline std::string make_book(int levels, bool shortest = false) {
  auto price = [shortest](double d) {
    if (!shortest) return std::to_string(d);
    char buf[32];
    auto result = std::to_chars(buf, buf + sizeof(buf), d);
    return std::string(buf, result.ptr);
  };
  std::string json = R"({"type":"book","symbol":"ES","bids":[)";
  for (int i = 0; i < levels; ++i) {
    if (i) json += ',';
    json += '[' + price(5300.0 - i * 0.25) + ',' + std::to_string(10 + i) + ']';
  }
  json += R"(],"asks":[)";
  for (int i = 0; i < levels; ++i) {
    if (i) json += ',';
    json += '[' + price(5300.25 + i * 0.25) + ',' + std::to_string(20 + i) + ']';
  }
  json += R"(],"imbalance":0.05,"ts":1749556800})";
  return json;
}

}  // namespace bench_frames

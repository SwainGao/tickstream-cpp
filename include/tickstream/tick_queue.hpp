#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "tickstream/spsc_ring.hpp"
#include "tickstream/types.hpp"

namespace tickstream {

/// A trade with owned symbol and exchange bytes. Raw JSON is not retained.
/// The alignment keeps neighboring slots from sharing 64-byte cache lines.
class alignas(64) QueuedTick {
 public:
  static constexpr std::size_t kSymbolCapacity = 32;    // bytes, no terminator required
  static constexpr std::size_t kExchangeCapacity = 16;  // bytes, no terminator required

  double price = 0.0;
  std::int64_t size = 0;
  std::int64_t ts = 0;          // Exchange Unix seconds.
  std::int64_t tsu = 0;         // Exchange Unix microseconds.
  std::int64_t recv_ts_ns = 0;  // Local monotonic nanoseconds, not Unix time.
  Side side = Side::Unknown;

  /// Views refer to this row until it is overwritten or destroyed.
  std::string_view symbol() const noexcept { return {symbol_, symbol_size_}; }
  std::string_view exch() const noexcept { return {exch_, exch_size_}; }

 private:
  friend class TickQueue;

  std::uint8_t symbol_size_ = 0;
  std::uint8_t exch_size_ = 0;
  char symbol_[kSymbolCapacity]{};
  char exch_[kExchangeCapacity]{};
};

/// Optional nonblocking handoff from one tick callback thread to one consumer.
/// Only the producer calls try_push() and mark_gap(); only the consumer calls
/// try_pop(). Stop both before destroying the queue. Diagnostics may be read
/// from either side. The ring reserves capacity() * sizeof(QueuedTick) bytes
/// at construction; pushes and pops do not allocate.
class TickQueue {
 public:
  /// Rounded up to a power of two, with a minimum of two usable rows.
  explicit TickQueue(std::size_t capacity) : ring_(capacity) {}

  std::size_t capacity() const noexcept { return ring_.capacity(); }

  /// Copy the callback-scoped Tick while its views are valid. An oversize tick
  /// is rejected before checking for fullness. Failure leaves queued rows
  /// untouched, counts the rejected attempt, and permanently latches a gap.
  bool try_push(const Tick& tick) noexcept {
    if (tick.symbol.size() > QueuedTick::kSymbolCapacity ||
        tick.exch.size() > QueuedTick::kExchangeCapacity) {
      return reject(dropped_oversize_);
    }

    QueuedTick row{};
    row.price = tick.price;
    row.size = tick.size;
    row.ts = tick.ts;
    row.tsu = tick.tsu;
    row.recv_ts_ns = tick.recv_ts_ns;
    row.side = tick.side;
    row.symbol_size_ = static_cast<std::uint8_t>(tick.symbol.size());
    row.exch_size_ = static_cast<std::uint8_t>(tick.exch.size());
    if (!tick.symbol.empty()) std::memcpy(row.symbol_, tick.symbol.data(), row.symbol_size_);
    if (!tick.exch.empty()) std::memcpy(row.exch_, tick.exch.data(), row.exch_size_);
    if (!ring_.try_push(row)) return reject(dropped_full_);
    return true;
  }

  /// False means empty; out is unchanged.
  bool try_pop(QueuedTick& out) noexcept { return ring_.try_pop(out); }

  /// Latch a known upstream gap without changing the local rejection counters.
  void mark_gap() noexcept { gap_.store(true, std::memory_order_release); }

  /// Reports loss for this queue's lifetime, not a position within the FIFO.
  bool gap_detected() const noexcept { return gap_.load(std::memory_order_acquire); }

  std::uint64_t dropped_full() const noexcept {
    return dropped_full_.load(std::memory_order_relaxed);
  }
  std::uint64_t dropped_oversize() const noexcept {
    return dropped_oversize_.load(std::memory_order_relaxed);
  }

 private:
  bool reject(std::atomic<std::uint64_t>& drop_counter) noexcept {
    // The single producer is the only writer; readers never update counters.
    drop_counter.store(drop_counter.load(std::memory_order_relaxed) + 1,
                       std::memory_order_relaxed);
    mark_gap();
    return false;
  }

  SpscRing<QueuedTick> ring_;
  // Monitoring or repeated rejects do not touch the ring's index cache lines.
  alignas(128) std::atomic<bool> gap_{false};
  std::atomic<std::uint64_t> dropped_full_{0};
  std::atomic<std::uint64_t> dropped_oversize_{0};
};

}  // namespace tickstream

#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <span>
#include <type_traits>

namespace tickstream {

/// Bounded lock-free single-producer single-consumer ring buffer.
///
/// * `T` must be trivially copyable and trivially destructible. Values are
///   copied via `std::memcpy` into/out of raw aligned storage (no object-lifetime
///   issues, works for structs with default member initializers).
/// * Capacity is rounded up to a power of two (minimum 2); all `capacity()`
///   elements fit simultaneously.
/// * Exactly one thread may call try_push()/try_push_batch() and exactly one
///   (other) thread may call try_pop()/try_pop_batch(). Producer and consumer
///   indices live on separate cache-line pairs with cached peer indices to
///   minimize cross-core MESI traffic. No locks, no allocation after construction.
/// * Warning: do NOT push structs containing non-owning `std::string_view` or
///   `std::span` (e.g. `Tick`, `BookFrame`) across threads unless copied into
///   owned fixed-width POD types first.
template <class T>
class SpscRing {
  static_assert(std::is_trivially_copyable_v<T>, "SpscRing requires a trivially copyable T");
  static_assert(std::is_trivially_destructible_v<T>,
                "SpscRing requires a trivially destructible T");

  static constexpr std::size_t kSlotAlign = std::max<std::size_t>(alignof(T), 64);
  static constexpr std::size_t kCacheLine = 128;  // avoids adjacent-line spatial prefetcher sharing
  static constexpr auto kMaxCapacity =
      std::size_t{1} << std::min(std::numeric_limits<std::size_t>::digits - 1, 62);

 public:
  explicit SpscRing(std::size_t capacity) {
    if (capacity > kMaxCapacity) throw std::bad_alloc();
    std::size_t cap = 2;
    while (cap < capacity) cap <<= 1;
    if (cap > std::numeric_limits<std::size_t>::max() / sizeof(T)) throw std::bad_alloc();
    capacity_ = cap;
    mask_ = cap - 1;
    slots_ = static_cast<std::byte*>(::operator new(sizeof(T) * cap, std::align_val_t{kSlotAlign}));
    head_.store(0, std::memory_order_relaxed);
    tail_.store(0, std::memory_order_relaxed);
    cached_head_ = 0;
    cached_tail_ = 0;
  }

  ~SpscRing() { ::operator delete(slots_, std::align_val_t{kSlotAlign}); }

  SpscRing(const SpscRing&) = delete;
  SpscRing& operator=(const SpscRing&) = delete;

  /// Producer side. Returns false when the ring is full.
  bool try_push(const T& value) noexcept {
    const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
    if (tail - cached_head_ >= capacity_) {
      cached_head_ = head_.load(std::memory_order_acquire);
      if (tail - cached_head_ >= capacity_) return false;
    }
    std::memcpy(slot_ptr(tail & mask_), std::addressof(value), sizeof(T));
    tail_.store(tail + 1, std::memory_order_release);
    return true;
  }

  /// Producer side batch push. Returns the number of elements pushed.
  std::size_t try_push_batch(std::span<const T> items) noexcept {
    if (items.empty()) return 0;
    const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
    std::uint64_t avail = capacity_ - (tail - cached_head_);
    if (avail < items.size()) {
      cached_head_ = head_.load(std::memory_order_acquire);
      avail = capacity_ - (tail - cached_head_);
    }
    const std::size_t n = std::min<std::size_t>(items.size(), static_cast<std::size_t>(avail));
    if (n == 0) return 0;
    const std::size_t index = tail & mask_;
    const std::size_t first = std::min(n, capacity_ - index);
    std::memcpy(slot_ptr(index), items.data(), first * sizeof(T));
    if (first < n) std::memcpy(slots_, items.data() + first, (n - first) * sizeof(T));
    tail_.store(tail + n, std::memory_order_release);
    return n;
  }

  /// Consumer side. Returns false when the ring is empty.
  bool try_pop(T& out) noexcept {
    const std::uint64_t head = head_.load(std::memory_order_relaxed);
    if (head == cached_tail_) {
      cached_tail_ = tail_.load(std::memory_order_acquire);
      if (head == cached_tail_) return false;
    }
    std::memcpy(std::addressof(out), slot_ptr(head & mask_), sizeof(T));
    head_.store(head + 1, std::memory_order_release);
    return true;
  }

  /// Consumer side batch pop. Returns the number of elements popped.
  std::size_t try_pop_batch(std::span<T> out) noexcept {
    if (out.empty()) return 0;
    const std::uint64_t head = head_.load(std::memory_order_relaxed);
    std::uint64_t avail = cached_tail_ - head;
    if (avail < out.size()) {
      cached_tail_ = tail_.load(std::memory_order_acquire);
      avail = cached_tail_ - head;
    }
    const std::size_t n = std::min<std::size_t>(out.size(), static_cast<std::size_t>(avail));
    if (n == 0) return 0;
    const std::size_t index = head & mask_;
    const std::size_t first = std::min(n, capacity_ - index);
    std::memcpy(out.data(), slot_ptr(index), first * sizeof(T));
    if (first < n) std::memcpy(out.data() + first, slots_, (n - first) * sizeof(T));
    head_.store(head + n, std::memory_order_release);
    return n;
  }

  std::size_t capacity() const noexcept { return capacity_; }

  bool empty() const noexcept {
    const std::uint64_t h = head_.load(std::memory_order_acquire);
    const std::uint64_t t = tail_.load(std::memory_order_acquire);
    return t == h;
  }

  /// Approximate number of buffered elements (for observability, not ordering).
  std::size_t size_approx() const noexcept {
    const std::uint64_t h = head_.load(std::memory_order_acquire);
    const std::uint64_t t = tail_.load(std::memory_order_acquire);
    // A monitor's head snapshot can be stale by the time it reads tail.
    return static_cast<std::size_t>(std::min<std::uint64_t>(t - h, capacity_));
  }

 private:
  void* slot_ptr(std::size_t index) noexcept { return slots_ + (index * sizeof(T)); }

  // Consumer-owned cache line pair.
  alignas(kCacheLine) std::atomic<std::uint64_t> head_{0};
  std::uint64_t cached_tail_{0};

  // Producer-owned cache line pair.
  alignas(kCacheLine) std::atomic<std::uint64_t> tail_{0};
  std::uint64_t cached_head_{0};

  // Immutable metadata.
  alignas(kCacheLine) std::byte* slots_{nullptr};
  std::size_t capacity_{0};
  std::size_t mask_{0};
};

}  // namespace tickstream

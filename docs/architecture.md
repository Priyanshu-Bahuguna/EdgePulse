# EdgePulse — System Architecture & Concurrency Design

## 1. Overview

**EdgePulse** is a two-process, multithreaded C++17 edge telemetry pipeline designed for Linux (`AF_UNIX`, POSIX shared memory, `CLOCK_MONOTONIC`, `eventfd`, `poll()`). Its architecture keeps the steady-state hot path strictly bounded in memory with zero heap allocations.

```text
+-----------------------------------+          IPC Boundary (IpcTransport)         +-----------------------------------------------+
|       sensor_sim (Producer)       |                                              |           edge_daemon (Receiver)              |
|                                   |   Option A: AF_UNIX SOCK_STREAM (non-block)  |                                               |
|  - Rate pacing (clock_nanosleep)  |   ---------------------------------------->  |  Ingestion Thread (Producer)                  |
|  - Burst generator                |   Option B: POSIX shm_open + mmap SPSC ring  |   - poll() + eventfd wakeup                   |
|  - Fault injection:               |   (zero-copy, zero-syscall steady state)     |   - Magic resync & IEEE 802.3 CRC32 check     |
|    * bad CRC32 bit flip           |                                              |   - Non-blocking try_push() (drop-newest)     |
|    * bad magic prefix             |                                              +----------------------+------------------------+
|    * sequence gaps                |                                                                     |
|    * abrupt disconnect            |                                              LockFreeRingBuffer<TelemetryPacket, 65536>
+-----------------------------------+                                              (or baseline MutexRingBuffer<TelemetryPacket, 65536>)
                                                                                                          |
                                                                                   +----------------------v------------------------+
                                                                                   |  Analytics Thread (Consumer)                  |
                                                                                   |   - LatencyTracker (HDR histogram P50/95/99)  |
                                                                                   |   - SequenceGapTracker (per-sensor)           |
                                                                                   |   - Rolling min/max/mean/EMA stats            |
                                                                                   |   - Drain-before-exit on SIGINT/SIGTERM       |
                                                                                   +-----------------------------------------------+
```

## 2. Wire Protocol (`TelemetryPacket`)

Every message crossing the IPC boundary is an explicit **32-byte**, little-endian binary frame (`include/protocol/telemetry_packet.hpp`, `src/protocol/crc32.cpp`).

| Byte Offset | Size | Field | Type | Description |
| :--- | :--- | :--- | :--- | :--- |
| `0..3` | 4 | `magic` | `uint32_t` | ASCII `"EDGP"` (`0x50474445` LE -> `45 44 47 50`) |
| `4..5` | 2 | `sensor_id` | `uint16_t` | Logical sensor identifier |
| `6..7` | 2 | `flags` | `uint16_t` | Bitmask (`Burst`, `Heartbeat`, `FaultInjected`) |
| `8..15` | 8 | `seq_num` | `uint64_t` | Per-sensor monotonic sequence counter |
| `16..23` | 8 | `timestamp_ns` | `uint64_t` | `CLOCK_MONOTONIC` timestamp at producer |
| `24..27` | 4 | `value` | `float` | IEEE 754 binary32 reading (`memcpy`-safe) |
| `28..31` | 4 | `crc32` | `uint32_t` | IEEE 802.3 CRC32 over bytes `[0..27]` |

**Key design guarantees:**
- Compile-time verification via `static_assert` on `sizeof(TelemetryPacket) == 32`, `offsetof(...)` for all 7 fields, `std::is_standard_layout_v`, `std::is_trivially_copyable_v`, and IEEE 754 32-bit `float`.
- Never casts raw socket bytes onto a struct pointer (`reinterpret_cast`), avoiding strict-aliasing UB, unaligned-access UB, and host-endianness bugs.
- Uses a `constexpr` 256-entry IEEE 802.3 CRC32 lookup table (polynomial `0xEDB88320`, verified against `"123456789"` -> `0xCBF43926`).
- `deserialize_packet()` leaves its output struct untouched if magic or CRC validation fails.

## 3. Lock-Free SPSC Ring Buffer — Memory Ordering Proof

`LockFreeRingBuffer<T, Capacity>` (`include/core/lock_free_ring_buffer.hpp`) assumes exactly one producer thread (`try_push`) and one consumer thread (`try_pop`).

### 3.1 Cache-Line Isolation (Preventing False Sharing)

Three `alignas(64)` structs isolate frequently mutated atomics on distinct 64-byte cache lines (verified by `static_assert(sizeof(...) == 64)` and unit tests):

- **`ProducerState` (64 bytes):** `std::atomic<uint64_t> write_idx` + producer-private `uint64_t cached_read_idx`.
- **`ConsumerState` (64 bytes):** `std::atomic<uint64_t> read_idx` + consumer-private `uint64_t cached_write_idx`.
- **`StatsState` (64 bytes):** `std::atomic<uint64_t> dropped_count` (kept off `ProducerState` so monitoring readers do not invalidate `write_idx`).
- **`buffer_`:** `alignas(64) std::array<T, Capacity>` inline storage (zero internal heap allocation). Large daemon/benchmark instances are allocated once at startup via `std::make_unique` to avoid overflowing default thread stacks.

### 3.2 Cached Remote Indices

- The producer only executes `consumer_.read_idx.load(memory_order_acquire)` when `write - cached_read_idx == Capacity` (the ring *appears* full).
- The consumer only executes `producer_.write_idx.load(memory_order_acquire)` when `cached_write_idx == read` (the ring *appears* empty).
- Because cached indices are strictly conservative (`cached_read_idx <= read_idx` and `cached_write_idx <= write_idx`), stale caches can never cause an overwrite or premature read; they only trigger a refresh when required.

### 3.3 Happens-Before Invariants

1. **Producer -> Consumer (slot visibility):**
   - Producer writes `buffer_[write & kMask] = item` (*sequenced-before*).
   - Producer executes `write_idx.store(write + 1, memory_order_release)`.
   - Consumer executes `write_idx.load(memory_order_acquire)` and observes `>= write + 1` (*synchronizes-with*).
   - Consumer reads `buffer_[read & kMask]` (*happens-after* producer's write).
2. **Consumer -> Producer (slot reuse safety):**
   - Consumer reads `out = buffer_[read & kMask]` (*sequenced-before*).
   - Consumer executes `read_idx.store(read + 1, memory_order_release)`.
   - Producer executes `read_idx.load(memory_order_acquire)` and observes `>= read + 1` (*synchronizes-with*).
   - Producer overwrites `buffer_[(read + Capacity) & kMask]` (*happens-after* consumer's read).
3. **Self-owned loads:**
   - Producer loads `write_idx` with `memory_order_relaxed` (sole writer).
   - Consumer loads `read_idx` with `memory_order_relaxed` (sole writer).
   - Producer increments `dropped_count` with relaxed load+store (sole writer, avoids `LOCK XADD`).
4. **Shutdown drain invariant:**
   - Producer sets `ingestion_done.store(true, memory_order_release)` only after its final `write_idx` release store.
   - Consumer observes `ingestion_done.load(memory_order_acquire) == true`, then performs one final `try_pop()` before exiting, guaranteeing zero lost tail packets.
5. **Counter wrap-around:**
   - `Capacity` is a power of two (`>= 2`), dividing `2^64`.
   - Unsigned subtraction `write - read` is exact modulo `2^64` across `UINT64_MAX -> 0` as long as occupancy `<= Capacity`, eliminating full-vs-empty ambiguity without wasting a slot.

## 4. IPC Transports Behind `IpcTransport`

### 4.1 `UnixSocketTransport` (`AF_UNIX`, `SOCK_STREAM`)
- Created with `SOCK_NONBLOCK | SOCK_CLOEXEC` (`accept4` sets the same flags atomically on accepted client fds).
- Writes use `MSG_NOSIGNAL` so abrupt client disconnects never kill the process with `SIGPIPE`.
- Once byte 0 of a 32-byte frame is written, `send_bytes_raw` retries via `poll(POLLOUT)` rather than dropping mid-frame (prevents tearing the byte stream).
- Receives into a fixed 4 KiB scratch buffer (`rx_buf_`) with zero heap allocations:
  - Handles arbitrary short reads (including 1 byte at a time).
  - Scans byte-by-byte for `"EDGP"` magic bytes (`bad_magic_bytes` counter) without discarding partial trailing magic prefixes (`< 4` bytes).
  - On CRC32 failure, increments `bad_crc_frames`. If the next boundary (`+32`) starts with valid magic, skips the 32-byte corrupt frame directly; otherwise advances by 1 byte to survive false magic bytes inside noise.
  - Checks `POLLIN` before `POLLHUP` and drains buffered complete frames even after `recv() == 0` or `ECONNRESET`.

### 4.2 `ShmRingTransport` (Phase 2 — POSIX `shm_open` + `mmap`)
- Maps a fixed-size, pointer-free `ShmLayout` (~512 KiB: `ShmHeader` + cache-line-isolated `write_idx`/`read_idx` + `16384` x 32-byte slots) with `MAP_SHARED`.
- Requires lock-free `std::atomic<uint64_t>` (`is_always_lock_free`) so inter-process synchronization operates directly on shared cache lines without process-local mutex tables.
- Enforces single-producer attachment via `compare_exchange_strong(0 -> 1)` on `client_connected`.
- `accept_client()` checks `state == 1u || state == 2u || write != read` so a fast, short-lived SHM client that publishes and closes before `accept_client()` wakes is still drained cleanly instead of hanging.
- Detects both clean disconnects (`client_connected == 2`) and abrupt `SIGKILL` crashes (`kill(client_pid, 0) == ESRCH` when empty).
- Uses a hybrid spin-then-`poll(wake_fd)` wait strategy: 256 `_mm_pause()` iterations (~1–5 us on modern x86) keeps saturated throughput high (12+ Mpkt/s) while falling back to 1 ms `poll()` when idle so CPU stays near 0% and `eventfd` wakes instantly. *(Tradeoff: at moderate paced rates such as 50k pps / 20 us spacing, packets can miss the brief spin window and incur ~0.5 ms average sleep wakeup latency, while `min` stays 0.28 us; tuning spin duration or adding `futex`/busy-poll mode trades idle CPU for sub-microsecond paced P50/P99.)*
- Steady-state transfers execute entirely in user space with **zero kernel copies and zero syscalls**.

## 5. Observability & Signal-Safe Lifecycle

- **`LatencyTracker`:** Fixed 3,791-bucket log-linear histogram (~30 KiB, L1d-friendly, O(1) insert, zero heap allocation). Resolutions span 100 ns (`< 10 us`), 1 us (`10 us..1 ms`), 10 us (`1..10 ms`), 100 us (`10..100 ms`), 1 ms (`100 ms..1 s`), and an overflow bucket (`>= 1 s`), returning conservative upper bounds clamped to `[min_ns, max_ns]`.
- **`SequenceGapTracker`:** Fixed array of 256 per-sensor states tracking missing packet counts, gap events, duplicates, and out-of-order packets with zero heap allocation.
- **Graceful Shutdown (`SIGINT`/`SIGTERM`):** Signal handler only sets `volatile sig_atomic_t g_shutdown_requested = 1` and writes 8 bytes to an `eventfd` (both async-signal-safe). Default signal handlers are restored before closing `wake_fd` during teardown.

## 6. Failure Modes & Edge Cases Handled

| Failure Mode | Mitigation |
| :--- | :--- |
| Stale socket / SHM object after crash | Server `unlink()` / `shm_unlink()` before creating fresh endpoint |
| Partial socket reads / coalesced frames | Fixed 4 KiB rx buffer loops until `>= 32` bytes available; drains all buffered frames before `poll()` |
| Corrupted header bytes / spoofed magic | Byte-by-byte magic resync; CRC32 check over bytes `[0..27]` before accepting payload |
| Consumer slower than producer | Non-blocking `try_push()` drops newest packet and increments atomic `dropped_count_` (bounded memory) |
| Abrupt client disconnect (`SO_LINGER=0` / `SIGKILL`) | `MSG_NOSIGNAL`, `ECONNRESET` drain, `kill(pid, 0) == ESRCH` detection on SHM, server returns to `accept_client()` |
| Silent narrowing / UB / data races | `-Werror -Wconversion -Wsign-conversion -Wshadow -Wpedantic`, `-fno-sanitize-recover=all`, ASan+UBSan, TSan, Valgrind |
| `/mnt/c/` WSL2 9P filesystem slowdown | Repository mirrored to native Linux ext4 (`~/projects/edge-telemetry-ring`) for builds, `AF_UNIX`, and benchmarks |
| Valgrind vs. sanitizer collision | Separate `build/debug`, `build/asan`, `build/tsan`, `build/release` trees; Valgrind runs solely on non-sanitized `build/debug` |
| TSan + Linux 6.x high-entropy ASLR | CI sets `vm.mmap_rnd_bits=28` before running TSan binaries |

## 7. Build System Tradeoffs

- Compiler warnings live on the `edgepulse_options` `INTERFACE` target so strict `-Werror -Wconversion` flags never break third-party `FetchContent` dependencies (GoogleTest).
- Sanitizer flags (`EDGEPULSE_SANITIZER=NONE|ASAN_UBSAN|TSAN`) are applied globally *before* `FetchContent_MakeAvailable(googletest)` so EdgePulse and GoogleTest share identical sanitizer ABI and shadow memory, while making incompatible combinations (`ASan + TSan`) unrepresentable.
- `CMAKE_CXX_EXTENSIONS OFF` enforces ISO `-std=c++17` rather than `-std=gnu++17`.
- `-fno-omit-frame-pointer` preserves reliable stack unwinding for ASan, TSan, and `perf`.

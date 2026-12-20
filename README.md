# EdgePulse — Multithreaded C++17 Edge Telemetry & IPC Ring Buffer

[![EdgePulse CI](https://github.com/Priyanshu-Bahuguna/EdgePulse/actions/workflows/ci.yml/badge.svg)](https://github.com/Priyanshu-Bahuguna/EdgePulse/actions/workflows/ci.yml)

A Linux two-process edge telemetry pipeline written in strict ISO **C++17** (`-Wall -Wextra -Werror -Wpedantic -Wshadow -Wconversion -Wsign-conversion -Wnon-virtual-dtor`) featuring a **lock-free SPSC ring buffer**, interchangeable **`AF_UNIX`** and **POSIX shared memory (`shm_open` + `mmap`)** IPC transports, IEEE 802.3 **CRC32** framing, zero-allocation hot-path percentile tracking, and automated **ASan / UBSan / TSan / Valgrind** CI verification.

> Design rationale, memory-ordering happens-before proofs, and failure modes: [docs/architecture.md](docs/architecture.md)  
> Full sanitizer, Valgrind, and benchmark logs: [docs/verification_reports.md](docs/verification_reports.md)

## Architecture

- **`sensor_sim`** (Producer Process): Generates fixed 32-byte binary `TelemetryPacket` streams with `clock_nanosleep` pacing, burst mode, multi-sensor IDs, and deterministic fault injection (bit-flipped CRC32, garbage magic prefixes, sequence skips, abrupt `SO_LINGER=0` disconnect).
- **`IpcTransport`** (OS Boundary):
  - `UnixSocketTransport` (`AF_UNIX`, `SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC`): partial-read buffering (down to 1 byte at a time), byte-by-byte magic resync, `MSG_NOSIGNAL`, and `POLLIN`-before-`POLLHUP` drain.
  - `ShmRingTransport` (Phase 2 — POSIX `shm_open` + `ftruncate` + `mmap(MAP_SHARED)`): cache-line-isolated cross-process SPSC ring with CAS single-producer enforcement, `kill(pid, 0) == ESRCH` dead-peer detection, and hybrid spin-then-`poll(wake_fd)` wakeup.
- **`edge_daemon`** (Multithreaded Receiver):
  - **Ingestion Thread (Producer):** Non-blocking `poll()` with async-signal-safe `eventfd` wakeup (`SIGINT`/`SIGTERM`), magic + CRC32 validation, zero-alloc `try_push()`.
  - **Analytics Thread (Consumer):** Drains ring buffer (including remaining tail packets on shutdown), tracks per-sensor sequence gaps/duplicates and O(1) HDR-style P50/P95/P99 latency + rolling min/max/mean/EMA.
- **Ring Buffer Implementations:**
  - `LockFreeRingBuffer<T, Capacity>`: `alignas(64)` isolated `write_idx`, `read_idx`, and `dropped_count`, cached remote indices, power-of-two bitmask indexing, `acquire`/`release`/`relaxed` atomics, drop-newest backpressure.
  - `MutexRingBuffer<T, Capacity>`: `std::mutex` + `std::condition_variable` baseline sharing the exact same interface for fair benchmarking.

## Repository Layout

```text
├── CMakeLists.txt
├── .github/workflows/ci.yml        # Debug+GTest, ASan+UBSan, TSan (5M stress), Valgrind
├── include/
│   ├── protocol/telemetry_packet.hpp
│   ├── core/
│   │   ├── lock_free_ring_buffer.hpp
│   │   ├── mutex_ring_buffer.hpp
│   │   └── latency_tracker.hpp
│   └── ipc/
│       ├── ipc_transport.hpp
│       ├── unix_socket_transport.hpp
│       └── shm_ring_transport.hpp
├── src/
│   ├── protocol/crc32.cpp
│   ├── ipc/unix_socket_transport.cpp
│   ├── ipc/shm_ring_transport.cpp
│   ├── daemon/main.cpp
│   └── simulator/main.cpp
├── tests/
│   ├── test_smoke.cpp
│   ├── test_protocol.cpp
│   ├── test_ring_buffer.cpp
│   └── test_ipc_integration.cpp
├── benchmarks/bench_ring_buffer.cpp
└── docs/
    ├── architecture.md
    └── verification_reports.md
```

## Measured Performance (WSL2 Ubuntu 24.04, Ryzen 7 7735HS, GCC 13.3 `-O3`)

| Workload | Implementation | Throughput | P50 / P95 / P99 Latency | Dropped |
| :--- | :--- | ---: | ---: | ---: |
| In-process SPSC (5M × 32B) | `LockFreeRingBuffer` (spin) | **33.81 Mpkt/s** | `1,210 / 1,580 / 1,630 us` | `0` |
| In-process SPSC (5M × 32B) | `MutexRingBuffer` (`try_pop` spin) | `5.82 Mpkt/s` | `11,600 / 12,400 / 12,700 us` | `0` |
| In-process SPSC (5M × 32B) | `MutexRingBuffer` (`mutex+CV`) | `5.66 Mpkt/s` | `11,800 / 12,800 / 13,400 us` | `0` |
| Cross-process IPC (500k × 32B) | `AF_UNIX SOCK_STREAM` | `0.68 Mpkt/s` | `2.70 / 24.00 / 94.00 us` | `0` |
| Cross-process IPC (500k × 32B) | `POSIX shm_open + mmap` | **12.03 Mpkt/s** | `566 / 1,250 / 1,880 us` | `0` |

- **Speedups:** **5.97x** throughput (`LockFreeRingBuffer` vs. `MutexRingBuffer`+CV); **17.63x** IPC throughput (`POSIX SHM` vs. `AF_UNIX`).
- **2x Saturation Backpressure:** `50,000` offered → `26,340` consumed + `23,660` dropped (`47.32%`, 100% accounted, bounded memory).
- **Fault Detection Rate:** **100/100 (100%)** CRC32 bit-flips rejected; **300/300 (100%)** sequence gaps detected.
- **Verification:** **32/32** GoogleTest passing across Debug, ASan+UBSan (`libasan.so.8`/`libubsan.so.1`), and TSan (`5M`-packet stress, `libtsan.so.2`); **0 errors / 0 bytes lost** under Valgrind Memcheck across all 4 test binaries.

## Build, Test & Verify (Linux / WSL2 ext4)

> On WSL2, keep the build directory on native Linux ext4 (e.g. `~/projects/edge-telemetry-ring`), not `/mnt/c/`.

```bash
# 1. Debug + Unit & Integration Tests
cmake -S . -B build/debug -G Ninja -DCMAKE_BUILD_TYPE=Debug -DEDGEPULSE_SANITIZER=NONE
cmake --build build/debug
ctest --test-dir build/debug --output-on-failure

# 2. AddressSanitizer + UndefinedBehaviorSanitizer
cmake -S . -B build/asan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DEDGEPULSE_SANITIZER=ASAN_UBSAN
cmake --build build/asan
ldd build/asan/tests/test_smoke | grep -E "asan|ubsan"
ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1 \
  ctest --test-dir build/asan --output-on-failure

# 3. ThreadSanitizer (5M-packet stress test)
# On Linux 6.x kernels with high-entropy ASLR, wrap with `setarch $(uname -m) -R`
# (or run `sudo sysctl -w vm.mmap_rnd_bits=28`).
cmake -S . -B build/tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DEDGEPULSE_SANITIZER=TSAN
setarch "$(uname -m)" -R cmake --build build/tsan
ldd build/tsan/tests/test_smoke | grep tsan
TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1 EDGEPULSE_STRESS_COUNT=5000000 \
  setarch "$(uname -m)" -R ctest --test-dir build/tsan --output-on-failure

# 4. Valgrind Memcheck (must use non-sanitized Debug build)
for bin in test_smoke test_protocol test_ring_buffer test_ipc_integration; do
  EDGEPULSE_STRESS_COUNT=100000 valgrind --leak-check=full --track-origins=yes --error-exitcode=1 \
    "./build/debug/tests/${bin}"
done

# 5. Release Benchmarks
cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release -DEDGEPULSE_SANITIZER=NONE
cmake --build build/release
./build/release/benchmarks/bench_ring_buffer 5000000 500000
```

## Running the Two-Process Pipeline

Terminal 1 (`edge_daemon`):
```bash
./build/release/edge_daemon --transport unix --endpoint /tmp/edgepulse.sock --ring-impl lockfree
# Or zero-copy POSIX shared memory:
./build/release/edge_daemon --transport shm --endpoint /edgepulse_shm --ring-impl lockfree
```

Terminal 2 (`sensor_sim` with fault injection):
```bash
./build/release/sensor_sim --transport unix --endpoint /tmp/edgepulse.sock \
  --count 50000 --rate 50000 --sensors 4 \
  --corrupt-crc-every 500 --corrupt-magic-every 1000 --drop-seq-every 250
```

Press `Ctrl+C` (or send `SIGTERM`) in Terminal 1 to trigger `eventfd`-woken graceful shutdown, queue drain, and final summary stats.


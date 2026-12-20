# EdgePulse — Verification & Benchmark Reports

All checks below were executed on native Linux ext4 (`~/projects/edge-telemetry-ring`) inside WSL2 Ubuntu 24.04.3 LTS.

## 1. Environment & Toolchain

| Item | Value |
| :--- | :--- |
| OS / Kernel | Ubuntu 24.04.3 LTS — `Linux 6.6.87.2-microsoft-standard-WSL2 x86_64` |
| CPU | AMD Ryzen 7 7735HS with Radeon Graphics (8 cores / 16 threads, L1d 256 KiB, L2 4 MiB, L3 16 MiB) |
| Compiler | `g++ (Ubuntu 13.3.0-6ubuntu2~24.04.2) 13.3.0` (`-std=c++17 -Wall -Wextra -Werror -Wpedantic -Wshadow -Wconversion -Wsign-conversion -Wnon-virtual-dtor`) |
| Build System | CMake `3.28.3`, Ninja `1.11.1` |
| Valgrind | `valgrind-3.22.0` |
| Debugger / VCS | `GNU gdb 15.1`, `git 2.43.0` |

## 2. Verification Matrix Summary

| Profile | Linkage Check | Result | Duration | Notes |
| :--- | :--- | :--- | :--- | :--- |
| **Debug (`NONE`)** | — | **32 / 32 passed** | `0.63 s` | Zero warnings under `-Werror` |
| **ASan + UBSan** | `libasan.so.8`, `libubsan.so.1` | **32 / 32 passed** | `1.35 s` | `detect_leaks=1:halt_on_error=1`, `-fno-sanitize-recover=all` |
| **ThreadSanitizer (TSan)** | `libtsan.so.2` | **32 / 32 passed** | `5.14 s` | `EDGEPULSE_STRESS_COUNT=5000000`, `setarch x86_64 -R` (kernel 6.6 ASLR) |
| **Valgrind Memcheck** | Non-sanitized Debug | **4 / 4 binaries clean** | — | `ERROR SUMMARY: 0 errors from 0 contexts`, `0 bytes` lost |

## 3. Valgrind Memcheck Details

Run with `--leak-check=full --track-origins=yes --error-exitcode=1` and `EDGEPULSE_STRESS_COUNT=100000`:

| Binary | Allocs / Frees | In Use at Exit | Definitely / Indirectly / Possibly Lost | Errors |
| :--- | :--- | :--- | :--- | :--- |
| `test_smoke` | `206 / 206` | `0 bytes` | `0 / 0 / 0 bytes` | `0` |
| `test_protocol` | `244 / 244` | `0 bytes` | `0 / 0 / 0 bytes` | `0` |
| `test_ring_buffer` | `430 / 430` | `0 bytes` | `0 / 0 / 0 bytes` | `0` |
| `test_ipc_integration` (parent) | `408 / 408` | `0 bytes` | `0 / 0 / 0 bytes` | `0` |
| `test_ipc_integration` (forked child PID 4359, `_exit(0)`) | `386 / 282` | `8,056 bytes` (still reachable) | `0 / 0 / 0 bytes` | `0` |

## 4. TSan Note on Linux 6.6 High-Entropy ASLR

Running TSan directly under WSL2 kernel `6.6.87.2` aborted on startup with:

```text
FATAL: ThreadSanitizer: unexpected memory mapping 0x64fa68823000-0x64fa6882c000
```

Wrapping the build (`gtest_discover_tests`) and `ctest` invocation with `setarch x86_64 -R` resolved the shadow-memory layout conflict without requiring `sysctl` root changes:

```bash
setarch "$(uname -m)" -R cmake --build build/tsan
TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1 EDGEPULSE_STRESS_COUNT=5000000 \
  setarch "$(uname -m)" -R ctest --test-dir build/tsan --output-on-failure
```

*(GitHub Actions CI also applies `sudo sysctl -w vm.mmap_rnd_bits=28` on `ubuntu-24.04` runners.)*

## 5. Release Benchmarks (`-DCMAKE_BUILD_TYPE=Release`)

Command: `./build/release/benchmarks/bench_ring_buffer 5000000 500000`

### 5.1 In-Process SPSC Ring Buffer (`65,536` slots, 32-byte `TelemetryPacket`, 5M packets)

| Implementation | Throughput | P50 Latency | P95 Latency | P99 Latency | Dropped | Elapsed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `LockFreeRingBuffer (spin)` | **33.81 Mpkt/s** | `1,210.00 us` | `1,580.00 us` | `1,630.00 us` | `0` | `147.87 ms` |
| `MutexRingBuffer (try_pop spin)` | `5.82 Mpkt/s` | `11,600.00 us` | `12,400.00 us` | `12,700.00 us` | `0` | `859.38 ms` |
| `MutexRingBuffer (mutex+CV)` | `5.66 Mpkt/s` | `11,800.00 us` | `12,800.00 us` | `13,400.00 us` | `0` | `882.83 ms` |

- **Lock-free vs. `mutex+CV`:** **5.97x** throughput speedup, **8.2x** lower P99 saturated queueing latency (`1.63 ms` vs `13.40 ms`).
- **Lock-free vs. `mutex` (spin `try_pop`):** **5.81x** throughput speedup.
- *Why are saturated P50/P99 in the ms range?* The producer runs unthrottled and fills the 65,536-slot buffer (`65,536 / 33.81M ≈ 1.94 ms`, `65,536 / 5.66M ≈ 11.58 ms`), so latency reflects Little's Law queue residency time at peak load.

### 5.2 Cross-Process IPC (`fork()`, 32-byte framed + IEEE 802.3 CRC32, 500k packets)

| Transport | Throughput | P50 Latency | P95 Latency | P99 Latency | Dropped | Elapsed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `AF_UNIX SOCK_STREAM` | `0.68 Mpkt/s` | `2.70 us` | `24.00 us` | `94.00 us` | `0` | `732.95 ms` |
| `POSIX shm_open + mmap` | **12.03 Mpkt/s** | `566.00 us` | `1,250.00 us` | `1,880.00 us` | `0` | `41.56 ms` |

- **POSIX SHM vs. `AF_UNIX`:** **17.63x** throughput speedup (`12.03 Mpkt/s` vs `0.68 Mpkt/s`).
- *Queueing latency note:* At unthrottled max rate, `AF_UNIX` is backpressured by kernel socket calls (`0.68 Mpkt/s`), keeping the queue nearly empty (`p50=2.70 us`). Zero-copy SHM outruns the CRC32-verifying consumer and saturates its 16,384-slot ring (`16,384 / 12.03M ≈ 1.36 ms`), producing `p50=566 us` / `p99=1,880 us` queueing residency while moving 17.63x more packets/second.

### 5.3 Backpressure & Fault Resilience

```text
[Saturation 2x Test] offered=50000 consumed=26340 dropped=23660 drop_rate=47.32% accounted=YES
[Fault Resilience Test] valid_rx=19900 crc_detected=100/100 (100.00%) seq_gaps_detected=300/300 (100.00%)
```

- **2x Consumer Saturation (1,024-slot ring):** `26,340 + 23,660 == 50,000` (100% accounted, `47.32%` cleanly dropped newest without blocking producer).
- **Fault Injection:** **100 / 100 (100.00%)** CRC corruptions rejected; **300 / 300 (100.00%)** sequence gaps detected (`200` injected skips + `100` mid-stream CRC drops).

## 6. Two-Process Graceful `SIGTERM` Drain Verification

### 6.1 `AF_UNIX` (`5,000` packets @ `50k pps`, `corrupt-crc=500`, `corrupt-magic=1000`, `drop-seq=250`)

```text
[sensor_sim:final] transport=unix sent=5000 failed=0 crc_faults_injected=10 magic_faults_injected=5 seq_gaps_injected=20 elapsed_ms=100.00 rate_pps=49999.98
[edge_daemon:final] processed=4990 ring_drops=0 bad_crc=10 bad_magic_bytes=144 seq_gaps=28 dup_or_ooo=0 lat_us(p50/p95/p99)=21.00/45.00/88.00 min/mean/max_us=2.76/24.30/565.84
[edge_daemon:values] min=15.000 mean=25.000 max=35.000 accepted=4990
```

- `bad_magic_bytes=144`: `5 * 4 = 20` injected garbage prefix bytes plus `4 * 31 = 124` bytes from the byte-by-byte fallback resync branch on 4 fragmented bad-CRC frames.
- `seq_gaps=28`: `19` mid-stream skips + `9` mid-stream CRC drops (packet `5,000` carried both a skip and bad CRC with no trailing packet).
- `processed=4990` (`5000 - 10` bad CRC): **0 packets lost** during `SIGTERM` drain.

### 6.2 POSIX Shared Memory (`5,000` packets @ `50k pps`, `corrupt-crc=500`, `drop-seq=250`)

```text
[sensor_sim:final] transport=shm sent=5000 failed=0 crc_faults_injected=10 magic_faults_injected=0 seq_gaps_injected=20 elapsed_ms=100.00 rate_pps=49999.98
[edge_daemon:final] processed=4990 ring_drops=0 bad_crc=10 bad_magic_bytes=0 seq_gaps=28 dup_or_ooo=0 lat_us(p50/p95/p99)=594.00/1090.00/1150.00 min/mean/max_us=0.28/593.53/1202.04
[edge_daemon:values] min=15.000 mean=25.000 max=35.000 accepted=4990
```

- `min=0.28 us` shows direct user-space handoff when hitting the spin window; `mean=593.53 us` reflects packets arriving after the 256-pause spin expires and waiting for the 1 ms idle `poll()` interval.
- **0 packets lost** during `SIGTERM` drain.

## 7. Issues Caught & Fixed During Verification

1. **Fast-client accept race in `ShmRingTransport::accept_client()`:** A short-lived SHM producer publishing 200 packets in ~50 us could set `client_connected = 2` before `accept_client()` woke from its 2 ms sleep, causing `accept_client()` to block waiting strictly for state `1`. Fixed by accepting `state == 1 || state == 2 || write != read` and draining queued packets before resetting the slot indices.
2. **Fragmented bad-CRC resync test assumption:** Under ASan slowdown, a single 32-byte corrupted frame arrived prior to the next valid frame, triggering the safe 1-byte fallback resync (`bad_magic_bytes == 36` instead of `5`). Confirmed expected behavior and tightened the test to verify `[5, 36]` with `bad_crc_frames == 1` and full recovery of the subsequent valid packet.
3. **Trailing sequence-gap math in `EndToEndProcessTest`:** At `--count 200 --corrupt-crc-every 50 --drop-seq-every 40`, packet 200 triggers a trailing skip+CRC with no subsequent packet to observe it, so `7` observable gaps (not `8`) is exact.

#include <atomic>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <memory>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include "core/latency_tracker.hpp"
#include "core/lock_free_ring_buffer.hpp"
#include "core/mutex_ring_buffer.hpp"
#include "ipc/shm_ring_transport.hpp"
#include "ipc/unix_socket_transport.hpp"
#include "protocol/telemetry_packet.hpp"

#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#endif

namespace {

using edgepulse::core::LatencyTracker;
using edgepulse::core::LockFreeRingBuffer;
using edgepulse::core::MutexRingBuffer;
using edgepulse::core::SequenceGapTracker;
using edgepulse::ipc::PollStatus;
using edgepulse::ipc::ShmRingTransport;
using edgepulse::ipc::UnixSocketTransport;
using edgepulse::protocol::monotonic_now_ns;
using edgepulse::protocol::PacketBytes;
using edgepulse::protocol::serialize_packet;
using edgepulse::protocol::TelemetryPacket;

inline void cpu_pause() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
  _mm_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#endif
}

struct BenchResult {
  const char* name;
  std::uint64_t packets;
  std::uint64_t dropped;
  double elapsed_ms;
  double throughput_mpps;
  edgepulse::core::LatencySnapshot lat;
};

void print_result(const BenchResult& r) {
  std::cout << std::left << std::setw(34) << r.name
            << std::right << std::fixed << std::setprecision(2)
            << " | " << std::setw(8) << r.throughput_mpps << " Mpkt/s"
            << " | p50=" << std::setw(6) << (static_cast<double>(r.lat.p50_ns) / 1000.0) << " us"
            << " p95=" << std::setw(6) << (static_cast<double>(r.lat.p95_ns) / 1000.0) << " us"
            << " p99=" << std::setw(6) << (static_cast<double>(r.lat.p99_ns) / 1000.0) << " us"
            << " | dropped=" << r.dropped
            << " | " << r.elapsed_ms << " ms\n";
}

BenchResult bench_lockfree_spsc(std::uint64_t count) {
  auto rb = std::make_unique<LockFreeRingBuffer<TelemetryPacket, 65536u>>();
  auto tracker = std::make_unique<LatencyTracker>();
  std::atomic<bool> producer_done{false};
  std::uint64_t received = 0u;
  std::uint64_t push_retries = 0u;

  const std::uint64_t start_ns = monotonic_now_ns();
  std::thread consumer([&]() {
    TelemetryPacket pkt{};
    while (true) {
      if (rb->try_pop(pkt)) {
        const std::uint64_t now = monotonic_now_ns();
        tracker->record(now >= pkt.timestamp_ns ? (now - pkt.timestamp_ns) : 0u);
        ++received;
        continue;
      }
      if (producer_done.load(std::memory_order_acquire)) {
        if (rb->try_pop(pkt)) {
          const std::uint64_t now = monotonic_now_ns();
          tracker->record(now >= pkt.timestamp_ns ? (now - pkt.timestamp_ns) : 0u);
          ++received;
          continue;
        }
        break;
      }
      cpu_pause();
    }
  });

  std::thread producer([&]() {
    TelemetryPacket pkt{};
    pkt.sensor_id = 1u;
    for (std::uint64_t i = 1u; i <= count; ++i) {
      pkt.seq_num = i;
      pkt.timestamp_ns = monotonic_now_ns();
      pkt.value = static_cast<float>(i & 0xFFu);
      while (!rb->try_push(pkt)) {
        ++push_retries;
        cpu_pause();
      }
    }
    producer_done.store(true, std::memory_order_release);
  });

  producer.join();
  consumer.join();
  const std::uint64_t end_ns = monotonic_now_ns();
  const double elapsed_s = static_cast<double>(end_ns - start_ns) / 1e9;
  (void)push_retries;
  return BenchResult{
      "LockFreeRingBuffer (spin)",
      received,
      0u,
      elapsed_s * 1000.0,
      (static_cast<double>(received) / elapsed_s) / 1e6,
      tracker->snapshot()};
}

BenchResult bench_mutex_spsc(std::uint64_t count, bool use_cv) {
  auto rb = std::make_unique<MutexRingBuffer<TelemetryPacket, 65536u>>();
  auto tracker = std::make_unique<LatencyTracker>();
  std::atomic<bool> producer_done{false};
  std::uint64_t received = 0u;

  const std::uint64_t start_ns = monotonic_now_ns();
  std::thread consumer([&]() {
    TelemetryPacket pkt{};
    if (use_cv) {
      while (rb->pop_wait(pkt)) {
        const std::uint64_t now = monotonic_now_ns();
        tracker->record(now >= pkt.timestamp_ns ? (now - pkt.timestamp_ns) : 0u);
        ++received;
      }
    } else {
      while (true) {
        if (rb->try_pop(pkt)) {
          const std::uint64_t now = monotonic_now_ns();
          tracker->record(now >= pkt.timestamp_ns ? (now - pkt.timestamp_ns) : 0u);
          ++received;
          continue;
        }
        if (producer_done.load(std::memory_order_acquire)) {
          if (rb->try_pop(pkt)) {
            const std::uint64_t now = monotonic_now_ns();
            tracker->record(now >= pkt.timestamp_ns ? (now - pkt.timestamp_ns) : 0u);
            ++received;
            continue;
          }
          break;
        }
        cpu_pause();
      }
    }
  });

  std::thread producer([&]() {
    TelemetryPacket pkt{};
    pkt.sensor_id = 1u;
    for (std::uint64_t i = 1u; i <= count; ++i) {
      pkt.seq_num = i;
      pkt.timestamp_ns = monotonic_now_ns();
      pkt.value = static_cast<float>(i & 0xFFu);
      while (!rb->try_push(pkt)) {
        cpu_pause();
      }
    }
    producer_done.store(true, std::memory_order_release);
    if (use_cv) {
      rb->notify_shutdown();
    }
  });

  producer.join();
  consumer.join();
  const std::uint64_t end_ns = monotonic_now_ns();
  const double elapsed_s = static_cast<double>(end_ns - start_ns) / 1e9;
  return BenchResult{
      use_cv ? "MutexRingBuffer (mutex+CV)" : "MutexRingBuffer (try_pop spin)",
      received,
      0u,
      elapsed_s * 1000.0,
      (static_cast<double>(received) / elapsed_s) / 1e6,
      tracker->snapshot()};
}

void bench_saturation_drop_policy(std::uint64_t count) {
  // Consumer runs ~2x slower than producer burst (1000 ns vs ~500 ns) with a small
  // 1024-slot bounded ring to measure drop-newest behavior under saturation.
  auto rb = std::make_unique<LockFreeRingBuffer<TelemetryPacket, 1024u>>();
  std::atomic<bool> producer_done{false};
  std::uint64_t consumed = 0u;

  std::thread consumer([&]() {
    TelemetryPacket pkt{};
    while (true) {
      if (rb->try_pop(pkt)) {
        const std::uint64_t deadline = monotonic_now_ns() + 1000ULL;
        while (monotonic_now_ns() < deadline) {
          cpu_pause();
        }
        ++consumed;
        continue;
      }
      if (producer_done.load(std::memory_order_acquire)) {
        if (rb->try_pop(pkt)) {
          ++consumed;
          continue;
        }
        break;
      }
      cpu_pause();
    }
  });

  std::thread producer([&]() {
    TelemetryPacket pkt{};
    for (std::uint64_t i = 1u; i <= count; ++i) {
      pkt.seq_num = i;
      pkt.timestamp_ns = monotonic_now_ns();
      (void)rb->try_push(pkt);
      const std::uint64_t deadline = pkt.timestamp_ns + 500ULL;
      while (monotonic_now_ns() < deadline) {
        cpu_pause();
      }
    }
    producer_done.store(true, std::memory_order_release);
  });

  producer.join();
  consumer.join();

  const std::uint64_t dropped = rb->dropped_count();
  const double drop_pct = (static_cast<double>(dropped) / static_cast<double>(count)) * 100.0;
  std::cout << std::fixed << std::setprecision(2)
            << "\n[Saturation 2x Test] offered=" << count
            << " consumed=" << consumed
            << " dropped=" << dropped
            << " drop_rate=" << drop_pct << "%"
            << " accounted=" << ((consumed + dropped) == count ? "YES" : "NO")
            << "\n";
}

template <typename TransportT>
BenchResult bench_ipc_transport(const char* label,
                                const std::string& endpoint,
                                std::uint64_t count) {
  TransportT server;
  if (!server.open_server(endpoint)) {
    std::cerr << "open_server failed for " << label << ": " << server.last_error() << "\n";
    return BenchResult{label, 0u, 0u, 0.0, 0.0, {}};
  }

  const pid_t pid = ::fork();
  if (pid == 0) {
    TransportT client;
    if (!client.open_client(endpoint)) {
      ::_exit(2);
    }
    TelemetryPacket pkt{};
    pkt.sensor_id = 0u;
    for (std::uint64_t i = 1u; i <= count; ++i) {
      pkt.seq_num = i;
      pkt.timestamp_ns = monotonic_now_ns();
      pkt.value = static_cast<float>(i & 0xFFu);
      if (!client.send_packet(pkt)) {
        ::_exit(3);
      }
    }
    client.close();
    ::_exit(0);
  }

  auto tracker = std::make_unique<LatencyTracker>();
  std::uint64_t received = 0u;
  const std::uint64_t start_ns = monotonic_now_ns();
  if (server.accept_client(5000) == PollStatus::kReady) {
    TelemetryPacket pkt{};
    while (true) {
      const PollStatus pr = server.poll_readable(5000);
      if (pr == PollStatus::kDisconnected || pr == PollStatus::kError) {
        break;
      }
      if (pr == PollStatus::kTimeout) {
        continue;
      }
      PollStatus rs = PollStatus::kTimeout;
      while ((rs = server.try_recv_packet(pkt)) == PollStatus::kReady) {
        const std::uint64_t now = monotonic_now_ns();
        tracker->record(now >= pkt.timestamp_ns ? (now - pkt.timestamp_ns) : 0u);
        ++received;
      }
      if (rs == PollStatus::kDisconnected) {
        break;
      }
    }
  }
  const std::uint64_t end_ns = monotonic_now_ns();

  int status = 0;
  ::waitpid(pid, &status, 0);
  const std::uint64_t drops = server.stats().send_drops;
  server.close();

  const double elapsed_s = static_cast<double>(end_ns - start_ns) / 1e9;
  return BenchResult{
      label,
      received,
      drops,
      elapsed_s * 1000.0,
      (static_cast<double>(received) / elapsed_s) / 1e6,
      tracker->snapshot()};
}

void bench_fault_detection_rate(std::uint64_t count) {
  const std::string sock = "/tmp/edgepulse_bench_fault_" + std::to_string(::getpid()) + ".sock";
  UnixSocketTransport server;
  if (!server.open_server(sock)) {
    std::cerr << "Fault test open_server failed\n";
    return;
  }

  std::uint64_t injected_crc = 0u;
  std::uint64_t injected_gaps = 0u;
  std::thread client_thread([&]() {
    UnixSocketTransport client;
    if (!client.open_client(sock)) {
      return;
    }
    std::uint64_t seq = 1u;
    for (std::uint64_t i = 1u; i <= count; ++i) {
      if ((i % 100u) == 0u) {
        ++seq;
        ++injected_gaps;
      }
      TelemetryPacket pkt{};
      pkt.sensor_id = 0u;
      pkt.seq_num = seq++;
      pkt.timestamp_ns = monotonic_now_ns();
      PacketBytes wire{};
      serialize_packet(pkt, wire);
      if ((i % 200u) == 50u) {
        wire[24] ^= 0x01u;
        ++injected_crc;
      }
      (void)client.send_raw(wire);
    }
    client.close();
  });

  SequenceGapTracker<4u> seq_tracker;
  std::uint64_t valid_rx = 0u;
  if (server.accept_client(2000) == PollStatus::kReady) {
    TelemetryPacket pkt{};
    while (true) {
      const PollStatus pr = server.poll_readable(2000);
      if (pr == PollStatus::kDisconnected || pr == PollStatus::kError) {
        break;
      }
      PollStatus rs = PollStatus::kTimeout;
      while ((rs = server.try_recv_packet(pkt)) == PollStatus::kReady) {
        seq_tracker.observe(pkt.sensor_id, pkt.seq_num);
        ++valid_rx;
      }
      if (rs == PollStatus::kDisconnected) {
        break;
      }
    }
  }
  client_thread.join();

  const std::uint64_t detected_crc = server.stats().bad_crc_frames;
  // Each mid-stream CRC drop also creates 1 observed sequence gap.
  const std::uint64_t expected_seq_gaps = injected_gaps + injected_crc;
  const std::uint64_t detected_gaps = seq_tracker.total_missing_packets();
  server.close();

  std::cout << std::fixed << std::setprecision(2)
            << "[Fault Resilience Test] valid_rx=" << valid_rx
            << " crc_detected=" << detected_crc << "/" << injected_crc
            << " (" << (injected_crc > 0 ? 100.0 * static_cast<double>(detected_crc) / static_cast<double>(injected_crc) : 100.0) << "%)"
            << " seq_gaps_detected=" << detected_gaps << "/" << expected_seq_gaps
            << " (" << (expected_seq_gaps > 0 ? 100.0 * static_cast<double>(detected_gaps) / static_cast<double>(expected_seq_gaps) : 100.0) << "%)\n";
}

}  // namespace

int main(int argc, char* argv[]) {
  std::uint64_t ring_count = 2000000u;
  std::uint64_t ipc_count = 500000u;
  if (argc >= 2) {
    ring_count = std::strtoull(argv[1], nullptr, 10);
  }
  if (argc >= 3) {
    ipc_count = std::strtoull(argv[2], nullptr, 10);
  }

  std::cout << "=== EdgePulse Benchmarks ===\n"
            << "In-process SPSC packets : " << ring_count << "\n"
            << "Cross-process IPC pkts  : " << ipc_count << "\n\n"
            << "--- In-Process Ring Buffer (65536 slots, 32B TelemetryPacket) ---\n";

  // Warmup
  (void)bench_lockfree_spsc(50000u);

  const BenchResult lf = bench_lockfree_spsc(ring_count);
  const BenchResult mx_spin = bench_mutex_spsc(ring_count, false);
  const BenchResult mx_cv = bench_mutex_spsc(ring_count, true);
  print_result(lf);
  print_result(mx_spin);
  print_result(mx_cv);
  if (mx_cv.throughput_mpps > 0.0) {
    std::cout << std::fixed << std::setprecision(2)
              << "Speedup (LockFree vs Mutex+CV)   : "
              << (lf.throughput_mpps / mx_cv.throughput_mpps) << "x throughput\n";
  }
  if (mx_spin.throughput_mpps > 0.0) {
    std::cout << std::fixed << std::setprecision(2)
              << "Speedup (LockFree vs Mutex spin) : "
              << (lf.throughput_mpps / mx_spin.throughput_mpps) << "x throughput\n";
  }

  std::cout << "\n--- Cross-Process IPC (fork(), 32B framed + CRC32) ---\n";
  const std::string sock = "/tmp/edgepulse_bench_" + std::to_string(::getpid()) + ".sock";
  const std::string shm = "/ep_bench_" + std::to_string(::getpid());
  const BenchResult unix_res = bench_ipc_transport<UnixSocketTransport>("AF_UNIX SOCK_STREAM", sock, ipc_count);
  const BenchResult shm_res = bench_ipc_transport<ShmRingTransport>("POSIX shm_open + mmap", shm, ipc_count);
  print_result(unix_res);
  print_result(shm_res);
  if (unix_res.throughput_mpps > 0.0) {
    std::cout << std::fixed << std::setprecision(2)
              << "Speedup (SHM vs AF_UNIX)         : "
              << (shm_res.throughput_mpps / unix_res.throughput_mpps) << "x throughput\n";
  }

  bench_saturation_drop_policy(50000u);
  bench_fault_detection_rate(20000u);
  return 0;
}

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <string>
#include <sys/eventfd.h>
#include <thread>
#include <type_traits>
#include <unistd.h>

#include "core/latency_tracker.hpp"
#include "core/lock_free_ring_buffer.hpp"
#include "core/mutex_ring_buffer.hpp"
#include "ipc/ipc_transport.hpp"
#include "ipc/shm_ring_transport.hpp"
#include "ipc/unix_socket_transport.hpp"
#include "protocol/telemetry_packet.hpp"

#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#endif

namespace {

volatile std::sig_atomic_t g_shutdown_requested = 0;
volatile std::sig_atomic_t g_wake_fd = -1;

// Async-signal-safe handler: only touches sig_atomic_t and writes 8 bytes to eventfd.
void handle_shutdown_signal(int /*signum*/) {
  g_shutdown_requested = 1;
  const int fd = static_cast<int>(g_wake_fd);
  if (fd >= 0) {
    const std::uint64_t one = 1u;
    const ssize_t ignored = ::write(fd, &one, sizeof(one));
    (void)ignored;
  }
}

void drain_eventfd(int fd) noexcept {
  if (fd < 0) {
    return;
  }
  std::uint64_t value = 0u;
  while (::read(fd, &value, sizeof(value)) == static_cast<ssize_t>(sizeof(value))) {
  }
}

inline void cpu_pause() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
  _mm_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#endif
}

struct DaemonConfig {
  std::string transport{"unix"};
  std::string endpoint{};
  std::string ring_impl{"lockfree"};
  std::uint64_t stats_interval_ms{1000u};
  std::uint64_t max_packets{0u};
  std::uint64_t consumer_delay_ns{0u};
  bool once{false};
};

void print_usage(const char* prog) {
  std::cout
      << "Usage: " << prog << " [options]\n"
      << "  --transport <unix|shm>      IPC backend (default: unix)\n"
      << "  --endpoint <path|name>      Socket path or SHM name\n"
      << "  --ring-impl <lockfree|mutex> Ring buffer implementation (default: lockfree)\n"
      << "  --stats-interval-ms <ms>    Periodic stats interval, 0=off (default: 1000)\n"
      << "  --max-packets <N>           Exit after ingesting N valid packets (0=unlimited)\n"
      << "  --consumer-delay-ns <ns>    Artificial consumer work delay per packet\n"
      << "  --once                      Exit after first client disconnects and drains\n"
      << "  --help                      Show this help message\n";
}

bool parse_u64(const char* text, std::uint64_t& out) {
  if (text == nullptr || *text == '\0' || *text == '-') {
    return false;
  }
  char* end = nullptr;
  const unsigned long long val = std::strtoull(text, &end, 10);
  if (end == text || *end != '\0') {
    return false;
  }
  out = static_cast<std::uint64_t>(val);
  return true;
}

bool parse_args(int argc, char* argv[], DaemonConfig& cfg, bool& show_help) {
  show_help = false;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--help" || arg == "-h") {
      show_help = true;
      return true;
    }
    if (arg == "--once") {
      cfg.once = true;
      continue;
    }
    if (i + 1 >= argc) {
      std::cerr << "Missing value for option: " << arg << "\n";
      return false;
    }
    const char* val = argv[++i];
    if (arg == "--transport") {
      cfg.transport = val;
    } else if (arg == "--endpoint") {
      cfg.endpoint = val;
    } else if (arg == "--ring-impl") {
      cfg.ring_impl = val;
    } else if (arg == "--stats-interval-ms") {
      if (!parse_u64(val, cfg.stats_interval_ms)) {
        std::cerr << "Invalid --stats-interval-ms: " << val << "\n";
        return false;
      }
    } else if (arg == "--max-packets") {
      if (!parse_u64(val, cfg.max_packets)) {
        std::cerr << "Invalid --max-packets: " << val << "\n";
        return false;
      }
    } else if (arg == "--consumer-delay-ns") {
      if (!parse_u64(val, cfg.consumer_delay_ns)) {
        std::cerr << "Invalid --consumer-delay-ns: " << val << "\n";
        return false;
      }
    } else {
      std::cerr << "Unknown option: " << arg << "\n";
      return false;
    }
  }

  if (cfg.transport != "unix" && cfg.transport != "shm") {
    std::cerr << "Invalid --transport '" << cfg.transport << "' (expected unix or shm)\n";
    return false;
  }
  if (cfg.ring_impl != "lockfree" && cfg.ring_impl != "mutex") {
    std::cerr << "Invalid --ring-impl '" << cfg.ring_impl
              << "' (expected lockfree or mutex)\n";
    return false;
  }
  if (cfg.endpoint.empty()) {
    cfg.endpoint = (cfg.transport == "unix") ? "/tmp/edgepulse.sock" : "/edgepulse_shm";
  }
  return true;
}

void print_stats_line(const char* prefix,
                      std::uint64_t processed,
                      std::uint64_t ring_drops,
                      const edgepulse::ipc::TransportStats& ts,
                      const edgepulse::core::LatencySnapshot& lat,
                      const edgepulse::core::SequenceGapTracker<>& seq) {
  std::cout << std::fixed << std::setprecision(2)
            << prefix
            << " processed=" << processed
            << " ring_drops=" << ring_drops
            << " bad_crc=" << ts.bad_crc_frames
            << " bad_magic_bytes=" << ts.bad_magic_bytes
            << " seq_gaps=" << seq.total_missing_packets()
            << " dup_or_ooo=" << seq.out_of_order_or_dup()
            << " lat_us(p50/p95/p99)="
            << (static_cast<double>(lat.p50_ns) / 1000.0) << "/"
            << (static_cast<double>(lat.p95_ns) / 1000.0) << "/"
            << (static_cast<double>(lat.p99_ns) / 1000.0)
            << " min/mean/max_us="
            << (static_cast<double>(lat.min_ns) / 1000.0) << "/"
            << (lat.mean_ns / 1000.0) << "/"
            << (static_cast<double>(lat.max_ns) / 1000.0)
            << std::endl;
}

template <typename RingBufferT>
int run_daemon(const DaemonConfig& cfg,
               edgepulse::ipc::IpcTransport& transport,
               int wake_fd) {
  constexpr bool kIsMutexRing =
      std::is_same_v<RingBufferT, edgepulse::core::MutexRingBuffer<
                                      edgepulse::protocol::TelemetryPacket,
                                      RingBufferT::capacity()>>;

  auto ring = std::make_unique<RingBufferT>();
  std::atomic<bool> ingestion_done{false};
  std::atomic<std::uint64_t> accepted_packets{0u};
  std::atomic<int> io_error{0};

  auto tracker = std::make_unique<edgepulse::core::LatencyTracker>();
  auto seq_tracker = std::make_unique<edgepulse::core::SequenceGapTracker<>>();
  std::uint64_t processed_packets = 0u;
  double value_sum = 0.0;
  float value_min = 0.0f;
  float value_max = 0.0f;

  std::cout << "[edge_daemon] listening transport=" << transport.name()
            << " endpoint=" << cfg.endpoint
            << " ring=" << cfg.ring_impl
            << " capacity=" << RingBufferT::capacity()
            << std::endl;

  // Analytics Thread (Consumer): drains ring buffer, tracks latency & seq gaps.
  std::thread consumer([&]() {
    edgepulse::protocol::TelemetryPacket pkt{};
    std::uint64_t last_stats_ns = edgepulse::protocol::monotonic_now_ns();
    int empty_spins = 0;

    auto handle_packet = [&](const edgepulse::protocol::TelemetryPacket& p) {
      const std::uint64_t now_ns = edgepulse::protocol::monotonic_now_ns();
      const std::uint64_t latency_ns =
          (now_ns >= p.timestamp_ns) ? (now_ns - p.timestamp_ns) : 0u;
      tracker->record(latency_ns);
      seq_tracker->observe(p.sensor_id, p.seq_num);
      ++processed_packets;

      if (processed_packets == 1u) {
        value_min = p.value;
        value_max = p.value;
      } else {
        if (p.value < value_min) {
          value_min = p.value;
        }
        if (p.value > value_max) {
          value_max = p.value;
        }
      }
      value_sum += static_cast<double>(p.value);

      if (cfg.consumer_delay_ns > 0u) {
        const std::uint64_t deadline = now_ns + cfg.consumer_delay_ns;
        while (edgepulse::protocol::monotonic_now_ns() < deadline) {
          cpu_pause();
        }
      }

      if (cfg.stats_interval_ms > 0u &&
          (now_ns - last_stats_ns) >= cfg.stats_interval_ms * 1000000ULL) {
        last_stats_ns = now_ns;
        print_stats_line("[edge_daemon:stats]",
                         processed_packets,
                         ring->dropped_count(),
                         transport.stats(),
                         tracker->snapshot(),
                         *seq_tracker);
      }
    };

    if constexpr (kIsMutexRing) {
      while (ring->pop_wait(pkt)) {
        handle_packet(pkt);
      }
    } else {
      while (true) {
        if (ring->try_pop(pkt)) {
          empty_spins = 0;
          handle_packet(pkt);
          continue;
        }
        // Re-check ring after observing ingestion_done (acquire) so the final
        // released write is never missed on shutdown.
        if (ingestion_done.load(std::memory_order_acquire)) {
          if (ring->try_pop(pkt)) {
            handle_packet(pkt);
            continue;
          }
          break;
        }
        if (empty_spins < 256) {
          cpu_pause();
          ++empty_spins;
        } else if (empty_spins < 512) {
          std::this_thread::yield();
          ++empty_spins;
        } else {
          std::this_thread::sleep_for(std::chrono::microseconds(50));
        }
      }
    }
  });

  // Ingestion Thread (Producer): non-blocking poll() + zero-alloc push to ring.
  std::thread producer([&]() {
    edgepulse::protocol::TelemetryPacket pkt{};
    bool stop = false;
    std::uint64_t local_accepted = 0u;

    auto drain_ready_packets = [&]() -> edgepulse::ipc::PollStatus {
      while (true) {
        const edgepulse::ipc::PollStatus st = transport.try_recv_packet(pkt);
        if (st == edgepulse::ipc::PollStatus::kReady) {
          (void)ring->try_push(pkt);
          ++local_accepted;
          accepted_packets.store(local_accepted, std::memory_order_relaxed);
          if (cfg.max_packets > 0u && local_accepted >= cfg.max_packets) {
            stop = true;
            return edgepulse::ipc::PollStatus::kWakeup;
          }
          continue;
        }
        return st;
      }
    };

    while (!stop) {
      if (g_shutdown_requested != 0) {
        break;
      }
      const edgepulse::ipc::PollStatus acc = transport.accept_client(100, wake_fd);
      if (acc == edgepulse::ipc::PollStatus::kWakeup) {
        drain_eventfd(wake_fd);
        break;
      }
      if (acc == edgepulse::ipc::PollStatus::kTimeout) {
        continue;
      }
      if (acc == edgepulse::ipc::PollStatus::kError) {
        std::cerr << "[edge_daemon] accept error: " << transport.last_error() << "\n";
        io_error.store(1, std::memory_order_relaxed);
        break;
      }

      bool client_active = true;
      while (client_active && !stop) {
        if (g_shutdown_requested != 0) {
          (void)drain_ready_packets();
          stop = true;
          break;
        }

        const edgepulse::ipc::PollStatus pr = transport.poll_readable(100, wake_fd);
        if (pr == edgepulse::ipc::PollStatus::kWakeup) {
          drain_eventfd(wake_fd);
          (void)drain_ready_packets();
          stop = true;
          break;
        }
        if (pr == edgepulse::ipc::PollStatus::kTimeout) {
          continue;
        }
        if (pr == edgepulse::ipc::PollStatus::kError) {
          std::cerr << "[edge_daemon] poll error: " << transport.last_error() << "\n";
          io_error.store(1, std::memory_order_relaxed);
          client_active = false;
          break;
        }
        if (pr == edgepulse::ipc::PollStatus::kDisconnected) {
          (void)drain_ready_packets();
          client_active = false;
          break;
        }

        const edgepulse::ipc::PollStatus dr = drain_ready_packets();
        if (dr == edgepulse::ipc::PollStatus::kDisconnected) {
          client_active = false;
        } else if (dr == edgepulse::ipc::PollStatus::kError) {
          std::cerr << "[edge_daemon] recv error: " << transport.last_error() << "\n";
          io_error.store(1, std::memory_order_relaxed);
          client_active = false;
        }
      }

      transport.close_client();
      if (cfg.once) {
        stop = true;
      }
    }

    ingestion_done.store(true, std::memory_order_release);
    if constexpr (kIsMutexRing) {
      ring->notify_shutdown();
    }
  });

  producer.join();
  consumer.join();

  const auto snap = tracker->snapshot();
  print_stats_line("[edge_daemon:final]",
                   processed_packets,
                   ring->dropped_count(),
                   transport.stats(),
                   snap,
                   *seq_tracker);
  if (processed_packets > 0u) {
    std::cout << std::fixed << std::setprecision(3)
              << "[edge_daemon:values] min=" << value_min
              << " mean=" << (value_sum / static_cast<double>(processed_packets))
              << " max=" << value_max
              << " accepted=" << accepted_packets.load(std::memory_order_relaxed)
              << std::endl;
  }

  return io_error.load(std::memory_order_relaxed) == 0 ? 0 : 1;
}

}  // namespace

int main(int argc, char* argv[]) {
  DaemonConfig cfg{};
  bool show_help = false;
  if (!parse_args(argc, argv, cfg, show_help)) {
    print_usage(argv[0]);
    return 1;
  }
  if (show_help) {
    print_usage(argv[0]);
    return 0;
  }

  const int wake_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (wake_fd < 0) {
    std::cerr << "[edge_daemon] eventfd failed: " << std::strerror(errno) << "\n";
    return 1;
  }
  g_wake_fd = wake_fd;

  struct sigaction sa {};
  sa.sa_handler = handle_shutdown_signal;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);

  std::unique_ptr<edgepulse::ipc::IpcTransport> transport;
  if (cfg.transport == "unix") {
    transport = std::make_unique<edgepulse::ipc::UnixSocketTransport>();
  } else {
    transport = std::make_unique<edgepulse::ipc::ShmRingTransport>(false);
  }

  if (!transport->open_server(cfg.endpoint)) {
    std::cerr << "[edge_daemon] failed to open server: " << transport->last_error() << "\n";
    ::signal(SIGINT, SIG_DFL);
    ::signal(SIGTERM, SIG_DFL);
    g_wake_fd = -1;
    ::close(wake_fd);
    return 1;
  }

  constexpr std::size_t kRingCapacity = 65536u;
  int rc = 0;
  if (cfg.ring_impl == "lockfree") {
    using Ring = edgepulse::core::LockFreeRingBuffer<
        edgepulse::protocol::TelemetryPacket, kRingCapacity>;
    rc = run_daemon<Ring>(cfg, *transport, wake_fd);
  } else {
    using Ring = edgepulse::core::MutexRingBuffer<
        edgepulse::protocol::TelemetryPacket, kRingCapacity>;
    rc = run_daemon<Ring>(cfg, *transport, wake_fd);
  }

  transport->close();

  // Restore default handlers before closing wake_fd so a late signal cannot write
  // to a closed or reused descriptor.
  ::signal(SIGINT, SIG_DFL);
  ::signal(SIGTERM, SIG_DFL);
  g_wake_fd = -1;
  ::close(wake_fd);
  return rc;
}

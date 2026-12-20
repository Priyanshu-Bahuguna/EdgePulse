#include <array>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <memory>
#include <string>
#include <time.h>
#include <vector>

#include "ipc/ipc_transport.hpp"
#include "ipc/shm_ring_transport.hpp"
#include "ipc/unix_socket_transport.hpp"
#include "protocol/telemetry_packet.hpp"

#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#endif

namespace {

volatile std::sig_atomic_t g_stop = 0;

void handle_signal(int /*signum*/) {
  g_stop = 1;
}

inline void cpu_pause() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
  _mm_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#endif
}

struct SimConfig {
  std::string transport{"unix"};
  std::string endpoint{};
  std::uint64_t count{10000u};
  std::uint64_t rate_pps{10000u};
  std::uint16_t sensors{1u};
  std::uint64_t burst_size{0u};
  std::uint64_t burst_interval_ms{100u};
  std::uint64_t corrupt_crc_every{0u};
  std::uint64_t corrupt_magic_every{0u};
  std::uint64_t drop_seq_every{0u};
  bool abrupt_disconnect{false};
};

void print_usage(const char* prog) {
  std::cout
      << "Usage: " << prog << " [options]\n"
      << "  --transport <unix|shm>      IPC backend (default: unix)\n"
      << "  --endpoint <path|name>      Socket path or SHM name\n"
      << "  --count <N>                 Packets to send, 0=until signal (default: 10000)\n"
      << "  --rate <pps>                Target packets/sec, 0=unlimited (default: 10000)\n"
      << "  --sensors <N>               Number of simulated sensors (default: 1)\n"
      << "  --burst-size <N>            Back-to-back burst packet count (0=off)\n"
      << "  --burst-interval-ms <ms>    Sleep interval between bursts (default: 100)\n"
      << "  --corrupt-crc-every <K>     Flip a payload bit after CRC every K packets\n"
      << "  --corrupt-magic-every <K>   Inject 4 garbage bytes before packet every K\n"
      << "  --drop-seq-every <K>        Skip one sequence number every K packets\n"
      << "  --abrupt-disconnect         Reset socket abruptly (SO_LINGER=0) on exit\n"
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

bool parse_args(int argc, char* argv[], SimConfig& cfg, bool& show_help) {
  show_help = false;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--help" || arg == "-h") {
      show_help = true;
      return true;
    }
    if (arg == "--abrupt-disconnect") {
      cfg.abrupt_disconnect = true;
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
    } else if (arg == "--count") {
      if (!parse_u64(val, cfg.count)) {
        return false;
      }
    } else if (arg == "--rate") {
      if (!parse_u64(val, cfg.rate_pps)) {
        return false;
      }
    } else if (arg == "--sensors") {
      std::uint64_t s = 0u;
      if (!parse_u64(val, s) || s == 0u || s > 65535u) {
        std::cerr << "Invalid --sensors (must be 1..65535): " << val << "\n";
        return false;
      }
      cfg.sensors = static_cast<std::uint16_t>(s);
    } else if (arg == "--burst-size") {
      if (!parse_u64(val, cfg.burst_size)) {
        return false;
      }
    } else if (arg == "--burst-interval-ms") {
      if (!parse_u64(val, cfg.burst_interval_ms)) {
        return false;
      }
    } else if (arg == "--corrupt-crc-every") {
      if (!parse_u64(val, cfg.corrupt_crc_every)) {
        return false;
      }
    } else if (arg == "--corrupt-magic-every") {
      if (!parse_u64(val, cfg.corrupt_magic_every)) {
        return false;
      }
    } else if (arg == "--drop-seq-every") {
      if (!parse_u64(val, cfg.drop_seq_every)) {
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
  if (cfg.endpoint.empty()) {
    cfg.endpoint = (cfg.transport == "unix") ? "/tmp/edgepulse.sock" : "/edgepulse_shm";
  }
  return true;
}

void sleep_until_ns(std::uint64_t target_ns) noexcept {
  constexpr std::uint64_t kSpinThresholdNs = 20000ULL;  // 20 us tail spin
  while (g_stop == 0) {
    const std::uint64_t now_ns = edgepulse::protocol::monotonic_now_ns();
    if (now_ns >= target_ns) {
      return;
    }
    const std::uint64_t remaining = target_ns - now_ns;
    if (remaining <= kSpinThresholdNs) {
      cpu_pause();
      continue;
    }
    const std::uint64_t sleep_target = target_ns - kSpinThresholdNs;
    struct timespec ts {};
    ts.tv_sec = static_cast<time_t>(sleep_target / 1000000000ULL);
    ts.tv_nsec = static_cast<long>(sleep_target % 1000000000ULL);
    ::clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, nullptr);
  }
}

}  // namespace

int main(int argc, char* argv[]) {
  SimConfig cfg{};
  bool show_help = false;
  if (!parse_args(argc, argv, cfg, show_help)) {
    print_usage(argv[0]);
    return 1;
  }
  if (show_help) {
    print_usage(argv[0]);
    return 0;
  }

  struct sigaction sa {};
  sa.sa_handler = handle_signal;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);

  std::unique_ptr<edgepulse::ipc::IpcTransport> transport;
  if (cfg.transport == "unix") {
    auto unix_tx = std::make_unique<edgepulse::ipc::UnixSocketTransport>();
    unix_tx->set_abrupt_close(cfg.abrupt_disconnect);
    transport = std::move(unix_tx);
  } else {
    auto shm_tx = std::make_unique<edgepulse::ipc::ShmRingTransport>(false);
    shm_tx->set_abrupt_close(cfg.abrupt_disconnect);
    transport = std::move(shm_tx);
  }

  if (!transport->open_client(cfg.endpoint)) {
    std::cerr << "[sensor_sim] failed to connect: " << transport->last_error() << "\n";
    return 1;
  }

  std::vector<std::uint64_t> next_seq(cfg.sensors, 1u);
  const std::uint64_t start_ns = edgepulse::protocol::monotonic_now_ns();
  std::uint64_t next_send_ns = start_ns;
  const std::uint64_t interval_ns =
      (cfg.rate_pps > 0u) ? (1000000000ULL / cfg.rate_pps) : 0u;

  std::uint64_t sent = 0u;
  std::uint64_t failed = 0u;
  std::uint64_t crc_faults = 0u;
  std::uint64_t magic_faults = 0u;
  std::uint64_t seq_faults = 0u;
  std::uint64_t burst_sent = 0u;

  const std::array<std::uint8_t, 4> kBadMagicBytes = {0xDEu, 0xADu, 0xBEu, 0xEFu};

  while (g_stop == 0 && (cfg.count == 0u || sent < cfg.count)) {
    const std::uint64_t idx = sent + 1u;
    const auto sensor_id = static_cast<std::uint16_t>(sent % cfg.sensors);

    if (cfg.drop_seq_every > 0u && (idx % cfg.drop_seq_every) == 0u) {
      ++next_seq[sensor_id];
      ++seq_faults;
    }

    const bool inject_magic =
        cfg.corrupt_magic_every > 0u && (idx % cfg.corrupt_magic_every) == 0u;
    if (inject_magic) {
      if (transport->send_bytes_raw(kBadMagicBytes.data(), kBadMagicBytes.size()) !=
          static_cast<ssize_t>(kBadMagicBytes.size())) {
        ++failed;
        break;
      }
      ++magic_faults;
    }

    edgepulse::protocol::TelemetryPacket pkt{};
    pkt.magic = edgepulse::protocol::kPacketMagic;
    pkt.sensor_id = sensor_id;
    pkt.flags = (cfg.burst_size > 0u) ? edgepulse::protocol::kFlagBurst
                                      : edgepulse::protocol::kFlagNone;
    pkt.seq_num = next_seq[sensor_id]++;
    pkt.timestamp_ns = edgepulse::protocol::monotonic_now_ns();
    // Deterministic synthetic waveform (sinusoid + sensor offset).
    pkt.value = 25.0f + static_cast<float>(sensor_id) * 1.5f +
                10.0f * std::sin(static_cast<float>(pkt.seq_num) * 0.01f);

    const bool inject_crc =
        cfg.corrupt_crc_every > 0u && (idx % cfg.corrupt_crc_every) == 0u;
    if (inject_crc) {
      pkt.flags = static_cast<std::uint16_t>(
          pkt.flags | edgepulse::protocol::kFlagFaultInjected);
    }

    edgepulse::protocol::PacketBytes wire{};
    edgepulse::protocol::serialize_packet(pkt, wire);
    if (inject_crc) {
      // Flip one bit in the serialized IEEE 754 payload after CRC32 computation.
      wire[24] ^= 0x01u;
      ++crc_faults;
    }

    if (!transport->send_raw(wire)) {
      ++failed;
      break;
    }
    ++sent;

    if (cfg.burst_size > 0u) {
      ++burst_sent;
      if (burst_sent >= cfg.burst_size) {
        burst_sent = 0u;
        sleep_until_ns(edgepulse::protocol::monotonic_now_ns() +
                       cfg.burst_interval_ms * 1000000ULL);
      }
    } else if (interval_ns > 0u) {
      next_send_ns += interval_ns;
      sleep_until_ns(next_send_ns);
    }
  }

  const std::uint64_t end_ns = edgepulse::protocol::monotonic_now_ns();
  const double elapsed_s = static_cast<double>(end_ns - start_ns) / 1e9;
  const double pps = (elapsed_s > 0.0) ? (static_cast<double>(sent) / elapsed_s) : 0.0;

  if (cfg.abrupt_disconnect) {
    transport->close_client();
  }
  transport->close();

  std::cout << std::fixed << std::setprecision(2)
            << "[sensor_sim:final]"
            << " transport=" << cfg.transport
            << " sent=" << sent
            << " failed=" << failed
            << " crc_faults_injected=" << crc_faults
            << " magic_faults_injected=" << magic_faults
            << " seq_gaps_injected=" << seq_faults
            << " elapsed_ms=" << (elapsed_s * 1000.0)
            << " rate_pps=" << pps
            << std::endl;

  return failed == 0u ? 0 : 1;
}

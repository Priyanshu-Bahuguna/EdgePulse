#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <fcntl.h>
#include <string>
#include <sys/eventfd.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include <gtest/gtest.h>

#include "core/latency_tracker.hpp"
#include "ipc/shm_ring_transport.hpp"
#include "ipc/unix_socket_transport.hpp"
#include "protocol/telemetry_packet.hpp"

namespace {

using edgepulse::core::LatencyTracker;
using edgepulse::core::SequenceGapTracker;
using edgepulse::ipc::PollStatus;
using edgepulse::ipc::ShmRingTransport;
using edgepulse::ipc::UnixSocketTransport;
using edgepulse::protocol::kFlagBurst;
using edgepulse::protocol::kPacketMagic;
using edgepulse::protocol::PacketBytes;
using edgepulse::protocol::TelemetryPacket;

std::string unique_sock_path(const char* tag) {
  static std::atomic<int> counter{0};
  return "/tmp/edgepulse_test_" + std::string(tag) + "_" +
         std::to_string(::getpid()) + "_" + std::to_string(++counter) + ".sock";
}

std::string unique_shm_name(const char* tag) {
  static std::atomic<int> counter{0};
  return "/ep_test_" + std::string(tag) + "_" +
         std::to_string(::getpid()) + "_" + std::to_string(++counter);
}

TelemetryPacket make_packet(std::uint16_t sensor_id,
                            std::uint64_t seq,
                            float value = 42.5f) {
  TelemetryPacket pkt{};
  pkt.magic = kPacketMagic;
  pkt.sensor_id = sensor_id;
  pkt.flags = kFlagBurst;
  pkt.seq_num = seq;
  pkt.timestamp_ns = edgepulse::protocol::monotonic_now_ns();
  pkt.value = value;
  return pkt;
}

TEST(LatencyTrackerTest, EmptyAndSingleSampleSnapshots) {
  LatencyTracker tracker;
  auto empty = tracker.snapshot();
  EXPECT_EQ(empty.count, 0u);
  EXPECT_EQ(empty.p50_ns, 0u);
  EXPECT_EQ(empty.p99_ns, 0u);

  tracker.record(42u);
  auto single = tracker.snapshot();
  EXPECT_EQ(single.count, 1u);
  EXPECT_EQ(single.min_ns, 42u);
  EXPECT_EQ(single.max_ns, 42u);
  EXPECT_EQ(single.p50_ns, 42u);
  EXPECT_EQ(single.p95_ns, 42u);
  EXPECT_EQ(single.p99_ns, 42u);

  tracker.reset();
  EXPECT_EQ(tracker.count(), 0u);
}

TEST(LatencyTrackerTest, MultiTierPercentilesAndOverflowBucket) {
  LatencyTracker tracker;
  for (int i = 0; i < 50; ++i) {
    tracker.record(500u);  // 0.5 us (Tier 0)
  }
  for (int i = 0; i < 45; ++i) {
    tracker.record(25000u);  // 25 us (Tier 1)
  }
  for (int i = 0; i < 4; ++i) {
    tracker.record(2500000u);  // 2.5 ms (Tier 2)
  }
  tracker.record(1500000000ULL);  // 1.5 s (Overflow)

  const auto snap = tracker.snapshot();
  EXPECT_EQ(snap.count, 100u);
  EXPECT_EQ(snap.overflow_count, 1u);
  EXPECT_EQ(snap.min_ns, 500u);
  EXPECT_EQ(snap.max_ns, 1500000000ULL);
  EXPECT_LE(snap.p50_ns, 1000u);
  EXPECT_GE(snap.p95_ns, 25000u);
  EXPECT_GE(snap.p99_ns, 2500000u);
}

TEST(SequenceGapTrackerTest, TracksGapsDuplicatesAndMultipleSensors) {
  SequenceGapTracker<4u> seq;
  seq.observe(0u, 1u);
  seq.observe(0u, 2u);
  seq.observe(0u, 5u);  // missing 3, 4 -> 2 missing
  seq.observe(0u, 4u);  // out-of-order/dup
  seq.observe(1u, 10u);
  seq.observe(1u, 11u);
  seq.observe(1u, 11u);  // duplicate
  seq.observe(9u, 1u);   // untracked (>= 4)

  EXPECT_EQ(seq.total_missing_packets(), 2u);
  EXPECT_EQ(seq.gap_events(), 1u);
  EXPECT_EQ(seq.out_of_order_or_dup(), 2u);
  EXPECT_EQ(seq.untracked_sensor_packets(), 1u);
}

TEST(UnixSocketTransportTest, RejectsOversizedEndpointPath) {
  UnixSocketTransport server;
  const std::string too_long(200u, 'a');
  EXPECT_FALSE(server.open_server(too_long));
}

TEST(UnixSocketTransportTest, OneByteAtATimePartialReadsAndBadMagicResync) {
  const std::string path = unique_sock_path("partial");
  UnixSocketTransport server;
  ASSERT_TRUE(server.open_server(path)) << server.last_error();

  std::thread client_thread([&]() {
    UnixSocketTransport client;
    ASSERT_TRUE(client.open_client(path)) << client.last_error();

    // Inject non-magic garbage including a partial magic prefix ("ED\x00").
    const std::array<std::uint8_t, 5> garbage = {0xDEu, 0xADu, 0x45u, 0x44u, 0x00u};
    for (std::uint8_t b : garbage) {
      ASSERT_EQ(client.send_bytes_raw(&b, 1u), 1);
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    // Send a valid packet 1 byte at a time.
    const auto p1 = make_packet(3u, 101u, 19.25f);
    PacketBytes w1{};
    edgepulse::protocol::serialize_packet(p1, w1);
    for (std::uint8_t b : w1) {
      ASSERT_EQ(client.send_bytes_raw(&b, 1u), 1);
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    // Send a bit-flipped CRC packet followed immediately by a valid packet.
    const auto p_bad = make_packet(3u, 102u, 20.0f);
    PacketBytes w_bad{};
    edgepulse::protocol::serialize_packet(p_bad, w_bad);
    w_bad[24] ^= 0x01u;
    ASSERT_TRUE(client.send_raw(w_bad));

    const auto p2 = make_packet(3u, 103u, 21.75f);
    ASSERT_TRUE(client.send_packet(p2));
    client.close();
  });

  ASSERT_EQ(server.accept_client(2000), PollStatus::kReady);
  std::vector<TelemetryPacket> received;
  while (received.size() < 2u) {
    const PollStatus pr = server.poll_readable(2000);
    ASSERT_EQ(pr, PollStatus::kReady);
    TelemetryPacket pkt{};
    while (true) {
      const PollStatus rs = server.try_recv_packet(pkt);
      if (rs == PollStatus::kReady) {
        received.push_back(pkt);
      } else if (rs == PollStatus::kTimeout) {
        break;
      } else {
        ASSERT_EQ(rs, PollStatus::kDisconnected);
        break;
      }
    }
  }

  client_thread.join();
  EXPECT_EQ(received.size(), 2u);
  EXPECT_EQ(received[0].seq_num, 101u);
  EXPECT_FLOAT_EQ(received[0].value, 19.25f);
  EXPECT_EQ(received[1].seq_num, 103u);
  EXPECT_FLOAT_EQ(received[1].value, 21.75f);
  // 5 leading garbage bytes are always discarded. If the corrupted frame arrives
  // before the next valid frame, fallback byte-by-byte resync also scans past the
  // remaining 31 corrupted bytes (5 + 31 = 36).
  EXPECT_GE(server.stats().bad_magic_bytes, 5u);
  EXPECT_LE(server.stats().bad_magic_bytes, 36u);
  EXPECT_EQ(server.stats().bad_crc_frames, 1u);
  EXPECT_GT(server.stats().short_reads, 0u);
  server.close();
}

TEST(UnixSocketTransportTest, AbruptDisconnectAndEventFdWakeup) {
  const std::string path = unique_sock_path("abrupt");
  UnixSocketTransport server;
  ASSERT_TRUE(server.open_server(path)) << server.last_error();

  std::thread client_thread([&]() {
    UnixSocketTransport client;
    client.set_abrupt_close(true);
    ASSERT_TRUE(client.open_client(path));
    ASSERT_TRUE(client.send_packet(make_packet(1u, 1u)));
    client.close_client();
  });

  ASSERT_EQ(server.accept_client(2000), PollStatus::kReady);
  std::uint64_t got = 0u;
  bool saw_disconnect = false;
  for (int iter = 0; iter < 50 && !saw_disconnect; ++iter) {
    const PollStatus pr = server.poll_readable(200);
    if (pr == PollStatus::kDisconnected) {
      saw_disconnect = true;
      break;
    }
    if (pr == PollStatus::kReady) {
      TelemetryPacket pkt{};
      const PollStatus rs = server.try_recv_packet(pkt);
      if (rs == PollStatus::kReady) {
        ++got;
      } else if (rs == PollStatus::kDisconnected) {
        saw_disconnect = true;
      }
    }
  }
  client_thread.join();
  EXPECT_TRUE(saw_disconnect);
  EXPECT_LE(got, 1u);
  server.close_client();

  // Verify wake_fd interrupts accept_client() immediately.
  const int wake_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  ASSERT_GE(wake_fd, 0);
  const std::uint64_t one = 1u;
  ASSERT_EQ(::write(wake_fd, &one, sizeof(one)), static_cast<ssize_t>(sizeof(one)));
  EXPECT_EQ(server.accept_client(5000, wake_fd), PollStatus::kWakeup);
  ::close(wake_fd);
  server.close();
}

TEST(ShmRingTransportTest, RejectsInvalidNameAndEnforcesSingleClient) {
  ShmRingTransport server;
  EXPECT_FALSE(server.open_server("/bad/name"));
  const std::string shm_name = unique_shm_name("single");
  ASSERT_TRUE(server.open_server(shm_name)) << server.last_error();

  ShmRingTransport c1;
  ShmRingTransport c2;
  ASSERT_TRUE(c1.open_client(shm_name)) << c1.last_error();
  EXPECT_FALSE(c2.open_client(shm_name));  // second concurrent producer rejected

  c1.close();
  server.close_client();

  // Reconnect after server reaps disconnected client.
  ASSERT_TRUE(c2.open_client(shm_name)) << c2.last_error();
  c2.close();
  server.close();
}

TEST(ShmRingTransportTest, DropWhenFullBackpressureAndFaultValidation) {
  const std::string shm_name = unique_shm_name("backp");
  ShmRingTransport server;
  ASSERT_TRUE(server.open_server(shm_name)) << server.last_error();

  ShmRingTransport client(true /* drop_when_full */);
  ASSERT_TRUE(client.open_client(shm_name)) << client.last_error();

  // Inject bad magic bytes + corrupted CRC frame + valid packet via byte stream.
  std::array<std::uint8_t, 32> garbage{};
  garbage.fill(0xAAu);
  ASSERT_EQ(client.send_bytes_raw(garbage.data(), 10u), 10);
  ASSERT_EQ(client.send_bytes_raw(garbage.data() + 10u, 22u), 22);

  PacketBytes bad_crc{};
  edgepulse::protocol::serialize_packet(make_packet(2u, 1u), bad_crc);
  bad_crc[25] ^= 0x02u;
  ASSERT_TRUE(client.send_raw(bad_crc));
  ASSERT_TRUE(client.send_packet(make_packet(2u, 2u, 77.5f)));

  TelemetryPacket out{};
  ASSERT_EQ(server.try_recv_packet(out), PollStatus::kReady);
  EXPECT_EQ(out.seq_num, 2u);
  EXPECT_FLOAT_EQ(out.value, 77.5f);
  EXPECT_EQ(server.stats().bad_magic_bytes, 32u);
  EXPECT_EQ(server.stats().bad_crc_frames, 1u);

  // Fill shared ring to capacity and verify next push drops newest.
  for (std::size_t i = 0; i < ShmRingTransport::kCapacity; ++i) {
    ASSERT_TRUE(client.send_packet(make_packet(2u, 100u + i)));
  }
  EXPECT_FALSE(client.send_packet(make_packet(2u, 999999u)));
  EXPECT_EQ(client.stats().send_drops, 1u);

  client.close();
  server.close();
}

TEST(ShmRingTransportTest, MultiProcessForkRoundTrip) {
  const std::string shm_name = unique_shm_name("fork");
  ShmRingTransport server;
  ASSERT_TRUE(server.open_server(shm_name)) << server.last_error();

  constexpr std::uint64_t kCount = 2000u;
  const pid_t pid = ::fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    ShmRingTransport client;
    if (!client.open_client(shm_name)) {
      ::_exit(2);
    }
    for (std::uint64_t i = 1u; i <= kCount; ++i) {
      if (!client.send_packet(make_packet(5u, i, static_cast<float>(i)))) {
        ::_exit(3);
      }
    }
    client.close();
    ::_exit(0);
  }

  ASSERT_EQ(server.accept_client(2000), PollStatus::kReady);
  std::uint64_t received = 0u;
  while (true) {
    const PollStatus pr = server.poll_readable(2000);
    ASSERT_NE(pr, PollStatus::kError);
    if (pr == PollStatus::kDisconnected) {
      break;
    }
    if (pr == PollStatus::kTimeout) {
      FAIL() << "Timed out waiting for forked SHM producer";
    }
    TelemetryPacket pkt{};
    PollStatus rs = PollStatus::kTimeout;
    while ((rs = server.try_recv_packet(pkt)) == PollStatus::kReady) {
      ++received;
      EXPECT_EQ(pkt.seq_num, received);
    }
    if (rs == PollStatus::kDisconnected) {
      break;
    }
  }

  int status = 0;
  ASSERT_EQ(::waitpid(pid, &status, 0), pid);
  EXPECT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
  EXPECT_EQ(received, kCount);
  server.close();
}

void run_two_process_e2e_test(const std::string& transport,
                              const std::string& endpoint) {
  int pipefd[2]{-1, -1};
  ASSERT_EQ(::pipe(pipefd), 0);

  const pid_t daemon_pid = ::fork();
  ASSERT_GE(daemon_pid, 0);
  if (daemon_pid == 0) {
    ::close(pipefd[0]);
    ::dup2(pipefd[1], STDOUT_FILENO);
    ::close(pipefd[1]);
    std::vector<std::string> args = {
        EDGEPULSE_DAEMON_BIN,
        "--transport", transport,
        "--endpoint", endpoint,
        "--ring-impl", "lockfree",
        "--stats-interval-ms", "0",
        "--once",
    };
    std::vector<char*> cargs;
    for (auto& s : args) {
      cargs.push_back(s.data());
    }
    cargs.push_back(nullptr);
    ::execv(EDGEPULSE_DAEMON_BIN, cargs.data());
    ::_exit(127);
  }
  ::close(pipefd[1]);

  // Wait briefly for daemon socket/SHM creation.
  std::this_thread::sleep_for(std::chrono::milliseconds(150));

  const pid_t sim_pid = ::fork();
  ASSERT_GE(sim_pid, 0);
  if (sim_pid == 0) {
    std::vector<std::string> args = {
        EDGEPULSE_SIM_BIN,
        "--transport", transport,
        "--endpoint", endpoint,
        "--count", "200",
        "--rate", "0",
        "--corrupt-crc-every", "50",
        "--drop-seq-every", "40",
    };
    std::vector<char*> cargs;
    for (auto& s : args) {
      cargs.push_back(s.data());
    }
    cargs.push_back(nullptr);
    ::execv(EDGEPULSE_SIM_BIN, cargs.data());
    ::_exit(127);
  }

  int sim_status = 0;
  ASSERT_EQ(::waitpid(sim_pid, &sim_status, 0), sim_pid);
  EXPECT_TRUE(WIFEXITED(sim_status));
  EXPECT_EQ(WEXITSTATUS(sim_status), 0);

  std::string output;
  std::array<char, 512> buf{};
  ssize_t n = 0;
  while ((n = ::read(pipefd[0], buf.data(), buf.size())) > 0) {
    output.append(buf.data(), static_cast<std::size_t>(n));
  }
  ::close(pipefd[0]);

  int daemon_status = 0;
  ASSERT_EQ(::waitpid(daemon_pid, &daemon_status, 0), daemon_pid);
  EXPECT_TRUE(WIFEXITED(daemon_status));
  EXPECT_EQ(WEXITSTATUS(daemon_status), 0);

  // 200 sent, 4 CRC-corrupted (50,100,150,200) -> 196 processed.
  EXPECT_NE(output.find("processed=196"), std::string::npos) << output;
  EXPECT_NE(output.find("bad_crc=4"), std::string::npos) << output;
  // Observable gaps before final valid packet (idx=199):
  //   4 injected skips (40,80,120,160) + 3 mid-stream dropped CRC packets (50,100,150) = 7.
  // The skip+CRC fault on the very last packet (idx=200) is trailing with no subsequent
  // packet to expose the gap to any receiver.
  EXPECT_NE(output.find("seq_gaps=7"), std::string::npos) << output;
}

TEST(EndToEndProcessTest, UnixSocketDaemonAndSimulatorFaultDetection) {
  run_two_process_e2e_test("unix", unique_sock_path("e2e"));
}

TEST(EndToEndProcessTest, ShmDaemonAndSimulatorFaultDetection) {
  run_two_process_e2e_test("shm", unique_shm_name("e2e"));
}

}  // namespace

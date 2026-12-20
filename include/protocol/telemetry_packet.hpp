#ifndef EDGEPULSE_PROTOCOL_TELEMETRY_PACKET_HPP_
#define EDGEPULSE_PROTOCOL_TELEMETRY_PACKET_HPP_

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <time.h>
#include <type_traits>

namespace edgepulse::protocol {

// Fixed wire size: 32 bytes, zero padding, explicit little-endian encoding.
inline constexpr std::size_t kPacketSize = 32;
inline constexpr std::size_t kCrcOffset = 28;
inline constexpr std::size_t kCrcCoveredBytes = 28;

// ASCII "EDGP" on the wire in little-endian byte order: 0x45, 0x44, 0x47, 0x50.
inline constexpr std::uint32_t kPacketMagic = 0x50474445u;
inline constexpr std::array<std::uint8_t, 4> kPacketMagicBytes = {
    0x45u, 0x44u, 0x47u, 0x50u};

// Packet bitmask flags (stored in uint16_t flags).
inline constexpr std::uint16_t kFlagNone = 0x0000u;
inline constexpr std::uint16_t kFlagBurst = 0x0001u;
inline constexpr std::uint16_t kFlagHeartbeat = 0x0002u;
inline constexpr std::uint16_t kFlagFaultInjected = 0x0004u;

// Wire layout (offset .. end-1):
//   [ 0 ..  3] magic        : uint32_t  ("EDGP", 0x50474445 LE)
//   [ 4 ..  5] sensor_id    : uint16_t
//   [ 6 ..  7] flags        : uint16_t
//   [ 8 .. 15] seq_num      : uint64_t  (per-sensor monotonic sequence)
//   [16 .. 23] timestamp_ns : uint64_t  (CLOCK_MONOTONIC nanoseconds)
//   [24 .. 27] value        : float     (IEEE 754 binary32)
//   [28 .. 31] crc32        : uint32_t  (IEEE 802.3 CRC32 over bytes [0..27])
struct TelemetryPacket {
  std::uint32_t magic{kPacketMagic};
  std::uint16_t sensor_id{0};
  std::uint16_t flags{kFlagNone};
  std::uint64_t seq_num{0};
  std::uint64_t timestamp_ns{0};
  float value{0.0f};
  std::uint32_t crc32{0};
};

static_assert(sizeof(TelemetryPacket) == kPacketSize,
              "TelemetryPacket must be exactly 32 bytes with zero padding");
static_assert(std::is_standard_layout_v<TelemetryPacket>,
              "TelemetryPacket must be standard layout");
static_assert(std::is_trivially_copyable_v<TelemetryPacket>,
              "TelemetryPacket must be trivially copyable");
static_assert(std::numeric_limits<float>::is_iec559 && sizeof(float) == 4,
              "IEEE 754 32-bit float is required for portable wire encoding");
static_assert(offsetof(TelemetryPacket, magic) == 0, "Unexpected magic offset");
static_assert(offsetof(TelemetryPacket, sensor_id) == 4, "Unexpected sensor_id offset");
static_assert(offsetof(TelemetryPacket, flags) == 6, "Unexpected flags offset");
static_assert(offsetof(TelemetryPacket, seq_num) == 8, "Unexpected seq_num offset");
static_assert(offsetof(TelemetryPacket, timestamp_ns) == 16, "Unexpected timestamp_ns offset");
static_assert(offsetof(TelemetryPacket, value) == 24, "Unexpected value offset");
static_assert(offsetof(TelemetryPacket, crc32) == 28, "Unexpected crc32 offset");

using PacketBytes = std::array<std::uint8_t, kPacketSize>;

enum class DecodeStatus : std::uint8_t {
  kOk = 0,
  kBadMagic = 1,
  kBadCrc = 2,
};

// IEEE 802.3 CRC32 (reflected polynomial 0xEDB88320, init 0xFFFFFFFF, xorout 0xFFFFFFFF).
// Standard check vector: crc32("123456789", 9) == 0xCBF43926.
std::uint32_t compute_crc32(const std::uint8_t* data, std::size_t len) noexcept;

// Computes the CRC32 over the serialized header+payload bytes [0..27].
std::uint32_t compute_packet_crc32(const TelemetryPacket& packet) noexcept;

// Explicitly serializes packet into little-endian wire bytes and writes the
// computed CRC32 into bytes [28..31]. Returns the computed CRC32.
std::uint32_t serialize_packet(const TelemetryPacket& packet, PacketBytes& out) noexcept;

// Validates magic header and CRC32 from little-endian wire bytes before
// decoding into out. Leaves out unmodified if validation fails.
DecodeStatus deserialize_packet(const PacketBytes& in, TelemetryPacket& out) noexcept;

// Checks whether the 4 bytes at ptr match the little-endian packet magic.
inline bool has_valid_magic(const std::uint8_t* bytes) noexcept {
  return bytes[0] == kPacketMagicBytes[0] &&
         bytes[1] == kPacketMagicBytes[1] &&
         bytes[2] == kPacketMagicBytes[2] &&
         bytes[3] == kPacketMagicBytes[3];
}

// Returns CLOCK_MONOTONIC timestamp in nanoseconds (shared system-wide on Linux).
inline std::uint64_t monotonic_now_ns() noexcept {
  struct timespec ts {};
  if (::clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
    return 0u;
  }
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

}  // namespace edgepulse::protocol

#endif  // EDGEPULSE_PROTOCOL_TELEMETRY_PACKET_HPP_

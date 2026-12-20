#include "protocol/telemetry_packet.hpp"

#include <cstring>

namespace edgepulse::protocol {
namespace {

constexpr std::uint32_t kCrc32Polynomial = 0xEDB88320u;

constexpr std::array<std::uint32_t, 256> make_crc32_table() noexcept {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < 256u; ++i) {
    std::uint32_t c = i;
    for (int bit = 0; bit < 8; ++bit) {
      if ((c & 1u) != 0u) {
        c = kCrc32Polynomial ^ (c >> 1u);
      } else {
        c >>= 1u;
      }
    }
    table[i] = c;
  }
  return table;
}

constexpr auto kCrc32Table = make_crc32_table();

inline void write_u16_le(std::uint8_t* dst, std::uint16_t value) noexcept {
  dst[0] = static_cast<std::uint8_t>(value & 0xFFu);
  dst[1] = static_cast<std::uint8_t>((value >> 8u) & 0xFFu);
}

inline void write_u32_le(std::uint8_t* dst, std::uint32_t value) noexcept {
  dst[0] = static_cast<std::uint8_t>(value & 0xFFu);
  dst[1] = static_cast<std::uint8_t>((value >> 8u) & 0xFFu);
  dst[2] = static_cast<std::uint8_t>((value >> 16u) & 0xFFu);
  dst[3] = static_cast<std::uint8_t>((value >> 24u) & 0xFFu);
}

inline void write_u64_le(std::uint8_t* dst, std::uint64_t value) noexcept {
  for (std::size_t i = 0; i < 8u; ++i) {
    dst[i] = static_cast<std::uint8_t>((value >> (i * 8u)) & 0xFFu);
  }
}

inline void write_f32_le(std::uint8_t* dst, float value) noexcept {
  // memcpy to uint32_t avoids strict-aliasing UB from reinterpret_cast.
  std::uint32_t bits = 0u;
  std::memcpy(&bits, &value, sizeof(bits));
  write_u32_le(dst, bits);
}

inline std::uint16_t read_u16_le(const std::uint8_t* src) noexcept {
  return static_cast<std::uint16_t>(
      static_cast<std::uint16_t>(src[0]) |
      static_cast<std::uint16_t>(static_cast<std::uint16_t>(src[1]) << 8u));
}

inline std::uint32_t read_u32_le(const std::uint8_t* src) noexcept {
  return static_cast<std::uint32_t>(src[0]) |
         (static_cast<std::uint32_t>(src[1]) << 8u) |
         (static_cast<std::uint32_t>(src[2]) << 16u) |
         (static_cast<std::uint32_t>(src[3]) << 24u);
}

inline std::uint64_t read_u64_le(const std::uint8_t* src) noexcept {
  std::uint64_t value = 0u;
  for (std::size_t i = 0; i < 8u; ++i) {
    value |= static_cast<std::uint64_t>(src[i]) << (i * 8u);
  }
  return value;
}

inline float read_f32_le(const std::uint8_t* src) noexcept {
  const std::uint32_t bits = read_u32_le(src);
  float value = 0.0f;
  std::memcpy(&value, &bits, sizeof(value));
  return value;
}

inline void encode_body(const TelemetryPacket& packet, PacketBytes& out) noexcept {
  write_u32_le(out.data() + 0, kPacketMagic);
  write_u16_le(out.data() + 4, packet.sensor_id);
  write_u16_le(out.data() + 6, packet.flags);
  write_u64_le(out.data() + 8, packet.seq_num);
  write_u64_le(out.data() + 16, packet.timestamp_ns);
  write_f32_le(out.data() + 24, packet.value);
}

}  // namespace

std::uint32_t compute_crc32(const std::uint8_t* data, std::size_t len) noexcept {
  std::uint32_t crc = 0xFFFFFFFFu;
  for (std::size_t i = 0; i < len; ++i) {
    const std::uint8_t idx = static_cast<std::uint8_t>((crc ^ data[i]) & 0xFFu);
    crc = kCrc32Table[idx] ^ (crc >> 8u);
  }
  return crc ^ 0xFFFFFFFFu;
}

std::uint32_t compute_packet_crc32(const TelemetryPacket& packet) noexcept {
  PacketBytes tmp{};
  encode_body(packet, tmp);
  return compute_crc32(tmp.data(), kCrcCoveredBytes);
}

std::uint32_t serialize_packet(const TelemetryPacket& packet, PacketBytes& out) noexcept {
  encode_body(packet, out);
  const std::uint32_t crc = compute_crc32(out.data(), kCrcCoveredBytes);
  write_u32_le(out.data() + kCrcOffset, crc);
  return crc;
}

DecodeStatus deserialize_packet(const PacketBytes& in, TelemetryPacket& out) noexcept {
  const std::uint32_t magic = read_u32_le(in.data() + 0);
  if (magic != kPacketMagic) {
    return DecodeStatus::kBadMagic;
  }

  const std::uint32_t expected_crc = compute_crc32(in.data(), kCrcCoveredBytes);
  const std::uint32_t stored_crc = read_u32_le(in.data() + kCrcOffset);
  if (expected_crc != stored_crc) {
    return DecodeStatus::kBadCrc;
  }

  out.magic = magic;
  out.sensor_id = read_u16_le(in.data() + 4);
  out.flags = read_u16_le(in.data() + 6);
  out.seq_num = read_u64_le(in.data() + 8);
  out.timestamp_ns = read_u64_le(in.data() + 16);
  out.value = read_f32_le(in.data() + 24);
  out.crc32 = stored_crc;
  return DecodeStatus::kOk;
}

}  // namespace edgepulse::protocol

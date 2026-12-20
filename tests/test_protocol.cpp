#include <array>
#include <cstdint>
#include <cstring>

#include <gtest/gtest.h>

#include "protocol/telemetry_packet.hpp"

namespace {

using namespace edgepulse::protocol;

TEST(ProtocolTest, PacketLayoutIsExactly32BytesWithZeroPadding) {
  EXPECT_EQ(sizeof(TelemetryPacket), 32u);
  EXPECT_EQ(offsetof(TelemetryPacket, magic), 0u);
  EXPECT_EQ(offsetof(TelemetryPacket, sensor_id), 4u);
  EXPECT_EQ(offsetof(TelemetryPacket, flags), 6u);
  EXPECT_EQ(offsetof(TelemetryPacket, seq_num), 8u);
  EXPECT_EQ(offsetof(TelemetryPacket, timestamp_ns), 16u);
  EXPECT_EQ(offsetof(TelemetryPacket, value), 24u);
  EXPECT_EQ(offsetof(TelemetryPacket, crc32), 28u);
}

TEST(ProtocolTest, Crc32MatchesStandardIeee8023Vectors) {
  const std::uint8_t empty = 0u;
  EXPECT_EQ(compute_crc32(&empty, 0u), 0x00000000u);

  const char* vec = "123456789";
  EXPECT_EQ(compute_crc32(reinterpret_cast<const std::uint8_t*>(vec), 9u),
            0xCBF43926u);
}

TEST(ProtocolTest, SerializationUsesExplicitLittleEndianEncoding) {
  TelemetryPacket pkt{};
  pkt.sensor_id = 0x1234u;
  pkt.flags = 0x0005u;
  pkt.seq_num = 0x0102030405060708ULL;
  pkt.timestamp_ns = 0x1122334455667788ULL;
  pkt.value = -12.5f;

  PacketBytes wire{};
  const std::uint32_t crc = serialize_packet(pkt, wire);

  // Magic "EDGP" -> 0x45, 0x44, 0x47, 0x50
  EXPECT_EQ(wire[0], 0x45u);
  EXPECT_EQ(wire[1], 0x44u);
  EXPECT_EQ(wire[2], 0x47u);
  EXPECT_EQ(wire[3], 0x50u);

  // sensor_id = 0x1234 LE
  EXPECT_EQ(wire[4], 0x34u);
  EXPECT_EQ(wire[5], 0x12u);

  // flags = 0x0005 LE
  EXPECT_EQ(wire[6], 0x05u);
  EXPECT_EQ(wire[7], 0x00u);

  // seq_num LE
  EXPECT_EQ(wire[8], 0x08u);
  EXPECT_EQ(wire[15], 0x01u);

  // timestamp_ns LE
  EXPECT_EQ(wire[16], 0x88u);
  EXPECT_EQ(wire[23], 0x11u);

  // IEEE 754 float -12.5f == 0xC1480000 LE
  EXPECT_EQ(wire[24], 0x00u);
  EXPECT_EQ(wire[25], 0x00u);
  EXPECT_EQ(wire[26], 0x48u);
  EXPECT_EQ(wire[27], 0xC1u);

  // CRC32 LE
  EXPECT_EQ(wire[28], static_cast<std::uint8_t>(crc & 0xFFu));
  EXPECT_EQ(wire[29], static_cast<std::uint8_t>((crc >> 8u) & 0xFFu));
  EXPECT_EQ(wire[30], static_cast<std::uint8_t>((crc >> 16u) & 0xFFu));
  EXPECT_EQ(wire[31], static_cast<std::uint8_t>((crc >> 24u) & 0xFFu));
}

TEST(ProtocolTest, RoundTripPreservesAllFields) {
  TelemetryPacket in{};
  in.sensor_id = 42u;
  in.flags = static_cast<std::uint16_t>(kFlagBurst | kFlagHeartbeat);
  in.seq_num = 0xFEDCBA9876543210ULL;
  in.timestamp_ns = monotonic_now_ns();
  in.value = 98.7654f;

  PacketBytes wire{};
  const std::uint32_t expected_crc = serialize_packet(in, wire);
  EXPECT_EQ(compute_packet_crc32(in), expected_crc);

  TelemetryPacket out{};
  ASSERT_EQ(deserialize_packet(wire, out), DecodeStatus::kOk);
  EXPECT_EQ(out.magic, kPacketMagic);
  EXPECT_EQ(out.sensor_id, in.sensor_id);
  EXPECT_EQ(out.flags, in.flags);
  EXPECT_EQ(out.seq_num, in.seq_num);
  EXPECT_EQ(out.timestamp_ns, in.timestamp_ns);
  EXPECT_FLOAT_EQ(out.value, in.value);
  EXPECT_EQ(out.crc32, expected_crc);
}

TEST(ProtocolTest, BadMagicIsRejectedWithoutModifyingOutput) {
  TelemetryPacket in{};
  in.sensor_id = 7u;
  in.seq_num = 99u;
  PacketBytes wire{};
  serialize_packet(in, wire);
  wire[0] ^= 0xFFu;

  TelemetryPacket out{};
  out.sensor_id = 123u;
  out.seq_num = 456u;
  EXPECT_EQ(deserialize_packet(wire, out), DecodeStatus::kBadMagic);
  EXPECT_EQ(out.sensor_id, 123u);
  EXPECT_EQ(out.seq_num, 456u);
}

TEST(ProtocolTest, SingleBitFlipInAnyHeaderPayloadOrCrcByteIsDetected) {
  TelemetryPacket in{};
  in.sensor_id = 11u;
  in.flags = kFlagBurst;
  in.seq_num = 555u;
  in.timestamp_ns = 123456789ULL;
  in.value = 3.14159f;

  PacketBytes base{};
  serialize_packet(in, base);

  for (std::size_t byte_idx = 0; byte_idx < kPacketSize; ++byte_idx) {
    PacketBytes corrupted = base;
    corrupted[byte_idx] ^= 0x01u;
    TelemetryPacket out{};
    out.seq_num = 999999u;
    const DecodeStatus status = deserialize_packet(corrupted, out);
    if (byte_idx < 4u) {
      EXPECT_EQ(status, DecodeStatus::kBadMagic) << "byte " << byte_idx;
    } else {
      EXPECT_EQ(status, DecodeStatus::kBadCrc) << "byte " << byte_idx;
    }
    EXPECT_EQ(out.seq_num, 999999u);
  }
}

TEST(ProtocolTest, MonotonicClockIsNonZeroAndNonDecreasing) {
  const std::uint64_t t1 = monotonic_now_ns();
  const std::uint64_t t2 = monotonic_now_ns();
  EXPECT_GT(t1, 0u);
  EXPECT_GE(t2, t1);
}

}  // namespace

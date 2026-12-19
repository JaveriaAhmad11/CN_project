// protocol.h
// ---------------------------------------------------------------------------
// The packet format used by every peer.  Everything is sent as a UDP datagram:
//
//   +-----+------+-------+-----+----------+-----------+-------+-----------+
//   | ver | type | flags | len | sender   | seq       | crc32 | payload   |
//   | 1 B | 1 B  | 1 B   | 2 B | 4 B      | 4 B       | 4 B   | 0..1000 B |
//   +-----+------+-------+-----+----------+-----------+-------+-----------+
//   header = 17 bytes, all numbers in network byte order (big endian)
//
//   ver    : protocol version (1)
//   type   : message type (see enum below)
//   flags  : bit0 = MORE (this packet is not the last piece of a message)
//   len    : number of payload bytes
//   sender : random id of the sending peer
//   seq    : sequence number of the packet (in an ACK packet: the seq being acknowledged)
//   crc32  : checksum of (first 13 header bytes + payload) -> detects corrupted packets
// ---------------------------------------------------------------------------
#pragma once
#include <cstdint>
#include <string>

static const uint8_t VERSION      = 1;
static const int     HEADER_SIZE  = 17;
static const int     MAX_PAYLOAD  = 1000;     // bytes of data in one UDP packet
static const uint8_t FLAG_MORE    = 1;

// ---- message types ----
enum MsgType : uint8_t {
    JOIN        = 1,   // "I am new"                         (unreliable, sent to bootstrap peer)
    JOIN_REPLY  = 2,   // list of members                    (unreliable)
    HEARTBEAT   = 3,   // "I am alive"                       (unreliable, every second)
    LEAVE       = 4,   // "I am leaving"                     (unreliable)
    ACK         = 5,   // acknowledgement of one packet      (unreliable)
    CHAT        = 6,   // chat text                          (reliable)
    SYNC_REQ    = 7,   // "send me the file list + chunk map"(reliable)
    SYNC_REPLY  = 8,   // file list + chunk map              (reliable)
    FILE_INFO   = 9,   // announce a newly shared file       (reliable)
    HAVE        = 10,  // "I now store chunk X"              (reliable)
    CHUNK_REQ   = 11,  // "send me chunk X"                  (reliable)
    CHUNK_DATA  = 12,  // the chunk bytes                    (reliable)
    CHUNK_PUT   = 13,  // "please store this chunk"          (reliable)
    CHUNK_NACK  = 14,   // "I do not have chunk X"            (reliable)
    PRIVMSG     = 15   // private one-to-one message         (reliable)
};

struct Packet {
    uint8_t  type = 0;
    uint8_t  flags = 0;
    uint32_t sender = 0;
    uint32_t seq = 0;
    std::string payload;
};

// ---- CRC-32 (the same polynomial as Ethernet / zip) ----
inline uint32_t crc32_update(uint32_t crc, const std::string& data) {
    for (unsigned char c : data) {
        crc ^= c;
        for (int k = 0; k < 8; k++)
            crc = (crc >> 1) ^ (0xEDB88320u & (0u - (crc & 1u)));
    }
    return crc;
}
inline uint32_t crc32(const std::string& data) {
    return ~crc32_update(0xFFFFFFFFu, data);
}

// ---- helpers to write / read numbers in network byte order ----
inline void put16(std::string& s, uint16_t v) { s.push_back(v >> 8); s.push_back(v & 0xFF); }
inline void put32(std::string& s, uint32_t v) {
    for (int shift = 24; shift >= 0; shift -= 8) s.push_back((v >> shift) & 0xFF);
}
inline uint16_t get16(const std::string& s, int pos) {
    return ((unsigned char)s[pos] << 8) | (unsigned char)s[pos + 1];
}
inline uint32_t get32(const std::string& s, int pos) {
    uint32_t v = 0;
    for (int i = 0; i < 4; i++) v = (v << 8) | (unsigned char)s[pos + i];
    return v;
}

// Build the bytes that are sent over UDP.
inline std::string make_packet(uint8_t type, uint8_t flags, uint32_t sender,
                               uint32_t seq, const std::string& payload) {
    std::string head;
    head.push_back(VERSION);
    head.push_back(type);
    head.push_back(flags);
    put16(head, payload.size());
    put32(head, sender);
    put32(head, seq);                                   // 13 bytes so far
    uint32_t crc = crc32(head + payload);
    put32(head, crc);                                   // 17 bytes
    return head + payload;
}

// Turn received bytes into a Packet. Returns false if the packet is damaged.
inline bool parse_packet(const std::string& data, Packet& p) {
    if ((int)data.size() < HEADER_SIZE) return false;
    if ((uint8_t)data[0] != VERSION) return false;
    uint16_t len = get16(data, 3);
    if ((int)data.size() != HEADER_SIZE + len) return false;
    std::string payload = data.substr(HEADER_SIZE);
    if (crc32(data.substr(0, 13) + payload) != get32(data, 13)) return false;   // corrupted
    p.type = data[1];
    p.flags = data[2];
    p.sender = get32(data, 5);
    p.seq = get32(data, 9);
    p.payload = payload;
    return true;
}

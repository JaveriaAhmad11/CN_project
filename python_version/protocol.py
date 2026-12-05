"""
protocol.py
-----------
The packet format used by ALL peers. Every other file imports from here.
If you change the protocol, change it ONLY here (and in your report).

Packet = HEADER (22 bytes) + PAYLOAD (0..1000 bytes)

Header fields (network byte order = big endian):
    version      1 byte   protocol version (1)
    type         1 byte   message type (see list below)
    flags        1 byte   bit0 = MORE (this packet is not the last fragment of a message)
    stream       1 byte   0 = control, 1 = chat, 2 = file
    sender_id    4 bytes  unique id of the sending peer
    seq          4 bytes  sequence number (per peer-pair and per stream; starts at 1)
    ack          4 bytes  in an ACK packet: the seq number being acknowledged
    payload_len  2 bytes  number of payload bytes
    crc32        4 bytes  checksum of (header without crc) + payload

Reliability: every message except JOIN, LEAVE, HEARTBEAT and ACK is "reliable": it is cut into
packets of <= 1000 bytes (all but the last carry FLAG_MORE), every packet gets the next seq of its
(peer, stream) pair, the receiver answers each packet with an ACK (type 6, ack field = seq that is
acknowledged, empty payload), and the sender repeats a packet until its ACK arrives.
Unreliable messages are sent once with seq = 0.

PAYLOADS (control messages are JSON, UTF-8):
    JOIN           {"name": str}
    JOIN_REPLY     {"peers": [{"id": int, "ip": str, "port": int, "name": str}, ...]}
    HEARTBEAT      {"name": str}
    LEAVE          (empty)
    ACK            (empty)
    CHAT           {"text": str, "time": float, "n": int}      n = 1,2,3.. per sender
    HISTORY        {"messages": [{"t": float, "id": int, "name": str, "text": str, "n": int}, ...]}
    FILE_LIST      {"files": [manifest, ...]}
                   manifest = {"file_id": 8 hex chars, "name": str, "size": int, "chunk_size": int,
                               "num_chunks": int, "chunk_hashes": [64 hex chars SHA-256 each],
                               "file_hash": 64 hex chars SHA-256 of the whole file}
    CHUNK_MAP      {file_id: {"<chunk index>": [peer id, ...], ...}, ...}
    CHUNK_ANNOUNCE {"file_id": str, "idx": int, "peer": int}   "peer stores chunk idx"
    CHUNK_REQUEST  {"file_id": str, "idx": int}
    CHUNK_NACK     {"file_id": str, "idx": int}                same fields as the request it answers
    CHUNK_DATA     binary: file_id (8 ASCII bytes) + idx (4 bytes) + mode (1 byte) + chunk bytes
                   mode 0 = answer to a CHUNK_REQUEST, mode 1 = "please store this chunk"

MESSAGE SEQUENCE OF EVERY OPERATION
    Join       new peer: JOIN -> bootstrap peer (or broadcast to UDP ports 5000-5009 if no bootstrap).
               Each peer that gets the JOIN answers with JOIN_REPLY, FILE_LIST, CHUNK_MAP, HISTORY.
               The newcomer sends JOIN to the peers named in JOIN_REPLY, then takes over its share:
               CHUNK_REQUEST -> CHUNK_DATA (mode 0) for every chunk assigned to it, then CHUNK_ANNOUNCE.
    Alive      HEARTBEAT to every peer once per second; silent for 5 s = dead (any packet counts).
    Chat       CHAT to every peer separately (reliable, stream 1).
    Share      FILE_LIST to all, then CHUNK_DATA (mode 1) to the REPLICAS holders of each chunk;
               every holder sends CHUNK_ANNOUNCE to all.
    Download   CHUNK_REQUEST -> CHUNK_DATA (mode 0) or CHUNK_NACK; chunks are requested from several
               peers at the same time; SHA-256 of every chunk and of the whole file is checked.
    Leave      LEAVE (sent 3 times). Crash: no packets -> peers declare it dead after 5 s.
               In both cases the survivors re-create the lost replicas (CHUNK_REQUEST -> CHUNK_DATA).

CHUNK PLACEMENT (storage.chunk_holders): chunk idx of a file is stored on the REPLICAS (=2) peers
with the highest SHA-256("<file_id>:<idx>:<peer id>"); every peer computes the same answer.
"""
import json
import struct
import zlib
from collections import namedtuple

VERSION = 1

HEADER_FORMAT = "!BBBBIIIHI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 22 bytes
MAX_PAYLOAD = 1000                            # bytes of data in one UDP packet

# ---------------- message types ----------------
JOIN = 1             # "I am new, who is here?"   (unreliable, broadcast or direct)
JOIN_REPLY = 2       # list of peers I know       (reliable)
LEAVE = 3            # "I am leaving"             (unreliable)
HEARTBEAT = 4        # "I am alive"               (unreliable)
CHAT = 5             # chat text                  (reliable)
ACK = 6              # acknowledgement            (unreliable)
FILE_LIST = 7        # manifests of shared files  (reliable)
CHUNK_MAP = 8        # who stores which chunk     (reliable)
CHUNK_ANNOUNCE = 9   # "I now store chunk X"      (reliable)
CHUNK_REQUEST = 10   # "send me chunk X"          (reliable)
CHUNK_DATA = 11      # chunk bytes                (reliable)
CHUNK_NACK = 12      # "I don't have chunk X"     (reliable)
HISTORY = 13         # recent chat messages for a newcomer (reliable, chat stream)

TYPE_NAMES = {
    1: "JOIN", 2: "JOIN_REPLY", 3: "LEAVE", 4: "HEARTBEAT", 5: "CHAT", 6: "ACK",
    7: "FILE_LIST", 8: "CHUNK_MAP", 9: "CHUNK_ANNOUNCE", 10: "CHUNK_REQUEST",
    11: "CHUNK_DATA", 12: "CHUNK_NACK", 13: "HISTORY",
}

# ---------------- streams (separate sequence numbers, so chat never waits for files) ----
STREAM_CONTROL = 0
STREAM_CHAT = 1
STREAM_FILE = 2

# ---------------- flags ----------------
FLAG_MORE = 1

# ---------------- chunk payload: file_id(8 bytes) + chunk_index(4) + mode(1) + data ----
CHUNK_HEADER = "!8sIB"
CHUNK_HEADER_SIZE = struct.calcsize(CHUNK_HEADER)
MODE_REPLY = 0   # answer to a CHUNK_REQUEST
MODE_PUSH = 1    # "please store this chunk" (used when a file is shared)

Packet = namedtuple("Packet", "type flags stream sender seq ack payload")


def make_packet(msg_type, stream, sender_id, seq, ack, payload=b"", flags=0):
    """Build the bytes to send over UDP."""
    head = struct.pack("!BBBBIIIH", VERSION, msg_type, flags, stream,
                       sender_id, seq, ack, len(payload))
    crc = zlib.crc32(head + payload) & 0xFFFFFFFF
    return head + struct.pack("!I", crc) + payload


def parse_packet(data):
    """Turn received bytes into a Packet. Returns None if the packet is broken."""
    if len(data) < HEADER_SIZE:
        return None
    version, msg_type, flags, stream, sender, seq, ack, length, crc = \
        struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])
    payload = data[HEADER_SIZE:]
    if version != VERSION or len(payload) != length:
        return None
    if (zlib.crc32(data[:HEADER_SIZE - 4] + payload) & 0xFFFFFFFF) != crc:
        return None  # corrupted
    return Packet(msg_type, flags, stream, sender, seq, ack, payload)


def pack_chunk(file_id, idx, mode, data):
    return struct.pack(CHUNK_HEADER, file_id.encode(), idx, mode) + data


def unpack_chunk(payload):
    file_id, idx, mode = struct.unpack(CHUNK_HEADER, payload[:CHUNK_HEADER_SIZE])
    return file_id.decode(), idx, mode, payload[CHUNK_HEADER_SIZE:]


def encode_json(obj):
    return json.dumps(obj).encode()


def decode_json(data):
    try:
        return json.loads(data.decode())
    except Exception:
        return {}
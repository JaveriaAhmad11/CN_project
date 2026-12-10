# Application-layer protocol of PeerShare (UDP peer-to-peer chat and file sharing)

Version 1. Everything is sent in UDP datagrams. There is no server: every peer runs the same program.
All numbers in binary fields are in **network byte order (big endian)**. Texts are plain ASCII/UTF-8.

## 1. Packet format

Every datagram = 17 byte header + payload (0 to 1000 bytes), so a datagram is at most 1017 bytes and
never needs IP fragmentation (Ethernet MTU 1500).

```
 0       1       2       3       5          9          13         17
 +-------+-------+-------+-------+----------+----------+----------+--------------+
 | ver   | type  | flags | len   | sender   | seq      | crc32    | payload      |
 | 1 B   | 1 B   | 1 B   | 2 B   | 4 B      | 4 B      | 4 B      | 0..1000 B    |
 +-------+-------+-------+-------+----------+----------+----------+--------------+
```

| Field | Size | Meaning |
|---|---|---|
| ver | 1 byte | protocol version = 1. Packets with another version are ignored. |
| type | 1 byte | message type (table 2) |
| flags | 1 byte | bit0 = MORE: this packet is not the last piece of a bigger message |
| len | 2 bytes | number of payload bytes |
| sender | 4 bytes | random id of the sending peer (chosen at start-up) |
| seq | 4 bytes | sequence number of this packet (1,2,3,... per destination peer). In an ACK packet: the seq that is acknowledged. For unreliable messages: 0. |
| crc32 | 4 bytes | CRC-32 (polynomial 0xEDB88320) of the first 13 header bytes followed by the payload. A packet with a wrong CRC, wrong length or wrong version is dropped. |

## 2. Message types

| Code | Name | Reliable | Payload (text unless said otherwise) | Purpose |
|---|---|---|---|---|
| 1 | JOIN | no | `<name>` | new peer announces itself to the bootstrap peer (repeated until answered) |
| 2 | JOIN_REPLY | no | lines `<id> <ip> <port> <name>` | list of the members the replier knows (first line = the replier itself) |
| 3 | HEARTBEAT | no | `<name>` | "I am alive", sent to every peer once per second |
| 4 | LEAVE | no | empty | polite goodbye (sent 3 times) |
| 5 | ACK | no | empty | acknowledges one packet: `seq` field = acknowledged seq |
| 6 | CHAT | yes | `<n> <text>` | chat message; n = 1,2,3.. per sender |
| 7 | SYNC_REQ | yes | empty | new peer asks for file list, chunk map and chat history |
| 8 | SYNC_REPLY | yes | lines `F ...`, `M ...`, `H ...` (below) | answer to SYNC_REQ |
| 9 | FILE_INFO | yes | line `F <name> <size> <num_chunks> <crc32>` | announces a newly shared file |
| 10 | HAVE | yes | `<name> <chunk index>` | "I now store this chunk" |
| 11 | CHUNK_REQ | yes | `<name> <chunk index>` | "send me this chunk" |
| 12 | CHUNK_DATA | yes | `<name> <index>\n` + the chunk bytes (binary) | answer to CHUNK_REQ |
| 13 | CHUNK_PUT | yes | same layout as CHUNK_DATA | "please store this chunk" (sharing a file) |
| 14 | CHUNK_NACK | yes | `<name> <chunk index>` | "I do not have this chunk" |

Lines of SYNC_REPLY:
* `F <name> <size> <num_chunks> <crc32 of the whole file>` : a shared file
* `M <name> <chunk index> <id> <id> ...` : the peers that store this chunk (chunk map)
* `H <sender id> <n> <sender name> <text>` : one of the last 50 chat messages

File names must not contain spaces; peer names must not contain spaces.

## 3. Reliable delivery over UDP (what we add to UDP)

Messages marked "reliable" travel through a **reliable channel** (one per remote peer, Selective Repeat):

1. A message is cut into packets of at most 1000 bytes; every packet except the last carries `MORE`.
2. Every packet gets the next `seq` of that channel (starting at 1). A copy is kept until it is acknowledged.
3. At most **16 packets** may be unacknowledged (sliding window); further packets wait in a queue.
4. The receiver answers **every** data packet with an ACK (also duplicates, because the first ACK may be lost).
5. If no ACK arrives within the timeout, the packet is sent again. Timeout = 2 x RTT, with
   RTT = 0.875 x RTT + 0.125 x sample (only packets sent once give a sample); minimum 50 ms,
   maximum 1 s; waiting time grows with the number of tries (x1, x2, x3, x4). After 20 tries the packet is given up.
6. The receiver drops duplicates (`seq` already delivered or buffered), keeps early packets in a buffer
   and delivers messages strictly in `seq` order. Because chat uses the same channel, messages of one
   sender arrive in order and exactly once.
7. Congestion control is not implemented (not required).

Unreliable messages (JOIN, JOIN_REPLY, HEARTBEAT, LEAVE, ACK) are sent once with `seq = 0`; they are
repeated by the application (JOIN every second, HEARTBEAT every second).

## 4. Rules (timers, storage, placement)

| Item | Value |
|---|---|
| Heartbeat | every 1 s to every known peer; any received packet refreshes the sender |
| Failure detection | no packet from a peer for 5 s => peer is removed ("crashed"); a peer that sent LEAVE is removed at once. A removed peer is ignored until it is restarted (a restart gets a new id). |
| Chunk size | 64 KB (a 2 MB file = 32 chunks); last chunk may be shorter |
| Integrity | every packet by CRC-32; the whole file by CRC-32 (from FILE_INFO) after a download |
| Replicas R | 2 copies of every chunk |
| Placement | peers sorted by id (N peers, ranks 0..N-1). Chunk i is stored on ranks `i mod N` and `(i+1) mod N`. |
| Share | the peer that shares a file sends CHUNK_PUT to the 2 holders of every chunk and keeps only the chunks it is a holder of |
| Join takeover | a new peer with rank r among N peers fetches every chunk with `i mod N = r` from a peer that stores it |
| Repair | when a peer leaves or crashes, for every chunk with fewer than 2 live copies the live peer with the lowest id that does not store it fetches it from a holder |
| Download | one worker thread per source peer; each takes a missing chunk that its peer stores; a chunk that a source does not answer within 3 s is never requested from that source again and is taken by a worker of another replica; a source that fails twice is dropped |

## 5. Message sequence of every operation

**Join** (new peer N, bootstrap peer A, other peers B, C)
1. N -> A: `JOIN`  (repeated every second until a reply arrives)
2. A -> N: `JOIN_REPLY` (members). N adds them and sends each a `HEARTBEAT`, so they learn about N.
3. N -> A: `SYNC_REQ`;  A -> N: `SYNC_REPLY` (files, chunk map, chat history)
4. For every chunk assigned to N: N -> holder: `CHUNK_REQ`;  holder -> N: `CHUNK_DATA`;  N -> all: `HAVE`

**Chat**: sender -> every peer: `CHAT` (reliable); every packet is answered by `ACK`.

**Share a file** (peer S): S -> all: `FILE_INFO`; S -> the 2 holders of each chunk: `CHUNK_PUT`;
every holder -> all: `HAVE`.

**Download** (peer D): for every missing chunk, D -> source: `CHUNK_REQ`; source -> D: `CHUNK_DATA`
(or `CHUNK_NACK`). Several sources are used at the same time. At the end the CRC-32 of the whole file is checked.

**Leave**: peer -> all: `LEAVE` (3 times). Survivors remove it and run the repair.

**Crash**: no packets for 5 s => survivors remove the peer and run the repair; a running download
switches to another replica of the missing chunks.

## 6. State of a remote peer (at every peer)

```
 (unknown) --JOIN / HEARTBEAT / JOIN_REPLY--> ALIVE --no packet for 5 s--> REMOVED (ignored)
                                               |--LEAVE-----------------------> REMOVED (ignored)
```

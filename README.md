# PeerShare: Serverless UDP Group Chat and Distributed File Sharing

Computer Networks project (C++17). PeerShare is a peer-to-peer application with **no central server**.
Every peer runs the same program and all communication uses UDP datagrams. The reliability of TCP
(sequence numbers, acknowledgements, retransmission, ordered delivery, duplicate removal) is implemented
by the application on top of UDP. The wire format and every protocol rule are specified in
[PROTOCOL.md](PROTOCOL.md).

## Features

| Feature | Description |
|---|---|
| Peer discovery and membership | A new peer joins through any running peer (`--bootstrap`). Heartbeats every second introduce all peers to each other and detect crashes (5 s of silence). |
| Reliable transfer over UDP | Selective Repeat: sequence numbers, per-packet ACKs, sliding window (16), adaptive retransmission timer, in-order delivery, duplicate removal, CRC-32 per packet. |
| Group chat | Messages arrive once and in order, also under packet loss. |
| Chat history | A late joiner receives the last 50 messages. |
| Private messages | `/msg NAME text` sends a message to one peer only. It is not stored in the chat history. |
| Distributed file storage | Files are cut into 64 KB chunks. Every chunk is stored on 2 peers and no peer holds a complete file. |
| File availability at joining | A new peer receives the file list and takes over its share of the chunks. |
| Multi-source download | Chunks are fetched from several peers in parallel and the whole file is verified with CRC-32. |
| Fault tolerance | If a source peer crashes during a download, its chunks are fetched from another replica. After a crash or a leave, the survivors re-create the lost replicas. |

## Requirements

* Linux or WSL (Ubuntu), `g++` with C++17 support, `make`
* No external libraries (standard library and POSIX sockets only)
* `python3` with `matplotlib` is needed only to draw the graphs of the experiments

```
sudo apt install g++ make
```

## Build

```
make
```

This creates the executable `./peer`. `make clean` removes it.

## Run the automated tests

Both tests start real peers (separate processes communicating over UDP on the local computer) and print
`PASS` or `FAIL` for every check.

**All requirements** (about 1.5 minutes). The last line must be `ALL TESTS PASSED`:

```
bash scripts/run_test.sh
```

It checks discovery, chat order under 10 % packet loss, chat history, two 2 MB files, the chunk
distribution (read from the storage folders), join takeover, multi-source download with loss, a peer
killed in the middle of a download, crash detection and re-creation of the lost replicas.

**Private messages.** The last line must be `ALL PRIVATE-MESSAGE TESTS PASSED`:

```
bash scripts/test_private.sh
```

It checks that a private message reaches only its receiver, arrives once and in order under 20 % packet
loss, that errors are reported (unknown name, own name, empty text), that group chat is not affected, and
that a late joiner never receives a private message.

## Run the peers manually

Open one terminal per peer in the project folder. The first peer has no `--bootstrap`; every other peer
gives the address of any running peer.

```
bash scripts/make_test_files.sh                          # creates work/file1.bin and work/file2.bin (2 MB each)
./peer --name A --port 5001
./peer --name B --port 5002 --bootstrap 127.0.0.1:5001
./peer --name C --port 5003 --bootstrap 127.0.0.1:5001
./peer --name D --port 5004 --bootstrap 127.0.0.1:5001
```

Options: `--name NAME` (no spaces), `--port PORT`, `--bootstrap IP:PORT`, `--loss P` (simulated packet loss,
for example `0.1`), `--dir FOLDER` (storage folder, default `data_NAME`).

Each peer stores its data in its own folder `data_NAME/` (`chunks/`, `downloads/`, `chat_history.txt`), so
the distribution of the chunks can be inspected with `ls`.

### Running on several computers

Start the first peer on one computer and give the other computers its real IP address:

```
./peer --name B --port 5002 --bootstrap 192.168.1.10:5001
```

All computers must be on the same network and must allow incoming UDP on the chosen ports. Some university
and mobile-hotspot networks block traffic between clients; a phone hotspot or a private router works.
On WSL 2, enable mirrored networking (`networkingMode=mirrored` in `.wslconfig`) so that the peers are
reachable from other computers.

A peer that was stopped and is started again must use `--bootstrap` again.

## Commands inside a peer

| Input | Meaning |
|---|---|
| `hello` | Any text that does not start with `/` is sent to the whole group |
| `/msg B hello` | Private message to peer B only |
| `/peers` | List the active peers |
| `/files` | Shared files and the number of chunks this peer stores |
| `/map file1.bin` | Which peers store each chunk of a file |
| `/share work/file1.bin` | Share a file (64 KB chunks, 2 copies of each) |
| `/download file1.bin` | Multi-source download, saved in `data_NAME/downloads/` |
| `/history` | Chat history of this peer |
| `/stats` | Retransmissions, duplicates and packets dropped by the loss simulation |
| `/loss 0.1` | Simulate 10 % packet loss for everything this peer sends (`/loss 0` turns it off) |
| `/delay 0.4` | Wait 0.4 s before each chunk request (leaves time to stop a peer during a download) |
| `/quit` | Leave the group politely. Ctrl+C or `kill -9` behaves like a crash |

## Demonstration

1. Start A, B, C and D as above. Type `/peers` in each. Send chat messages from two peers.
2. In A: `/share work/file1.bin` and `/share work/file2.bin`.
3. In D: `/files` and `/map file1.bin` (every chunk is on 2 peers). In another terminal:
   `for p in A B C D; do echo $p $(ls data_$p/chunks | wc -l); done` (no peer holds all chunks).
4. Start a fifth peer: `./peer --name E --port 5005 --bootstrap 127.0.0.1:5001`. It prints the earlier chat
   messages and `took over N chunks as my share`.
5. In D: `/delay 0.4`, then `/download file1.bin`. While it runs, press Ctrl+C in B's terminal.
6. D prints `[failover] B does not answer ...` and `DOWNLOAD OK ... CRC-32 verified`. Check the result with
   `cmp work/file1.bin data_D/downloads/file1.bin`.
7. The other peers print `[-] B crashed` and `[repair] re-created N chunk replicas`.
8. Private message: in A type `/msg C this is secret`. Only C prints `[private from A] this is secret`, A
   prints `[private to C] this is secret`, and the other peers print nothing.

To start again, delete the folders `data_*`, `work`, `work_test` and `work_private`.

## Design summary

* **Discovery:** a new peer sends `JOIN` to a bootstrap peer and receives the member list; heartbeats then introduce it to everybody.
* **Chat:** one reliable unicast per peer; per-sender order and exactly-once delivery come from the reliable channel.
* **Private message:** message type `PRIVMSG`, one reliable unicast to the named peer, not added to the history.
* **History:** a new peer receives the last 50 messages; the pair (sender, message number) shows each message once.
* **Storage:** chunk *i* is stored on the peers with rank `i mod N` and `(i+1) mod N` in the sorted list of peer ids.
* **Join:** the new peer takes over the chunks with `i mod N` equal to its rank.
* **Leave or crash:** the survivors re-create every chunk that has fewer than 2 live copies.
* **Download:** one worker thread per source; a source that does not answer within 3 s loses that chunk to another replica.

## Project structure

| File | Content |
|---|---|
| `src/protocol.h` | Packet format (17-byte header), message types, CRC-32 |
| `src/reliable.h` | Reliable channel over UDP: sequence numbers, ACKs, window, retransmission timer, ordering |
| `src/common.h` | Settings, global state, UDP send function with loss simulation |
| `src/membership.h` | Peer table, join, heartbeat |
| `src/chat.h` | Group chat, chat history, private messages |
| `src/storage.h` | Chunks on disk, chunk map, file list |
| `src/transfer.h` | File sharing and placement, join takeover, multi-source download, failover, repair |
| `src/peer.cpp` | Message handler, receiver and timer threads, console commands, `main` |
| `scripts/run_test.sh` | Automated test of all requirements |
| `scripts/test_private.sh` | Automated test of private messages |
| `scripts/experiments.sh`, `scripts/plot_results.py` | Measurements (CSV files in `results/`) and graphs |
| `PROTOCOL.md` | Protocol specification |

## Notes

* Peer discovery uses a bootstrap peer; LAN broadcast and multicast are not used.
* The program was tested on one computer with simulated packet loss, and with three peers on three laptops
  connected through a phone hotspot.
* Peer names must be unique and must not contain spaces, because `/msg` selects the receiver by name.
* A peer that has been declared dead is ignored until it is restarted (a restart creates a new peer id).
* Extra chunk copies created by joins and repairs are not deleted, so some chunks may have three copies.
* The chat history keeps the last 50 messages.
* With only two peers, each peer necessarily stores every chunk (2 copies); the distribution needs at least three peers.
* Packets are protected against damage by CRC-32; chat, private messages and files are not encrypted.
  There is no congestion control.
* File names must not contain spaces.

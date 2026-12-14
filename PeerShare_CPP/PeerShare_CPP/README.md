# PeerShare: serverless UDP group chat + distributed file sharing (C++)

Computer Networks project. There is **no server**: every peer runs the same program, all messages are
UDP datagrams, and the reliability of TCP (sequence numbers, ACKs, retransmission, ordering, duplicate
removal) is implemented by us on top of UDP. The full protocol is in **PROTOCOL.md**.

Language: C++17 (g++, Linux / WSL), only the standard library and the socket API.
Threads and mutexes are used as in Lab 6, UDP sockets as in Lab 7.

## Files and the requirement each one solves

| File | Requirement |
|---|---|
| `src/protocol.h` | packet format (17 byte header, version, types, CRC-32) |
| `src/reliable.h` | reliable data transfer over UDP: seq numbers, ACK, sliding window, retransmission timer, in-order delivery, duplicate removal |
| `src/common.h` | settings, global state, lossy send (packet loss simulation for tests) |
| `src/membership.h` | peer discovery (bootstrap peer), peer list, heartbeat |
| `src/chat.h` | group chat (ordered, no duplicates) and chat history |
| `src/storage.h` | chunks on disk, chunk map (who stores which chunk), file list |
| `src/transfer.h` | file sharing + replica placement, file availability at joining, multi-source download, failover, repair |
| `src/peer.cpp` | message handler, receiver / timer threads, console commands, `main` |
| `scripts/run_test.sh` | **one command that tests every requirement** |
| `scripts/experiments.sh`, `scripts/plot_results.py` | measurements and graphs (`results/`) |

## Build
    sudo apt install g++ make        # only if they are not installed
    make

## ONE command: run everything and see whether every requirement is satisfied
    make && bash scripts/run_test.sh

It starts 4 real peers (separate processes talking over UDP on this laptop, ports 5001-5004), then a 5th
peer, and prints PASS / FAIL for: discovery, chat order with 10 % packet loss, chat history, two 2 MB files,
**the chunk distribution** (chunks stored per peer and copies per chunk, read from the disk folders),
join takeover, multi-source download with loss, a peer killed in the middle of a download, crash detection
and re-creation of the lost replicas. The last line must be `ALL TESTS PASSED` (takes about 1.5 minutes).

Because everything runs on one laptop, every peer has its own folder `data_NAME/chunks/` (that is what
"stored on a different peer" means here), so you can see the distribution with `ls`.

## Run 4 peers by hand (4 terminals, same laptop)
    bash scripts/make_test_files.sh                     # creates work/file1.bin and work/file2.bin (2 MB each)
    ./peer --name A --port 5001
    ./peer --name B --port 5002 --bootstrap 127.0.0.1:5001
    ./peer --name C --port 5003 --bootstrap 127.0.0.1:5001
    ./peer --name D --port 5004 --bootstrap 127.0.0.1:5001

The first peer has no `--bootstrap`; every other peer needs the address of one running peer (only for
joining). On several computers use the real IP, e.g. `--bootstrap 192.168.1.10:5001`.
Peer names must not contain spaces. Options: `--loss 0.1` (simulated packet loss), `--dir FOLDER`.

## Commands inside a peer
| Input | Meaning |
|---|---|
| `hello` | any text without `/` is sent to the whole group |
| `/peers` | active peers |
| `/files` | shared files and how many chunks this peer stores |
| `/map file1.bin` | which peers store each chunk |
| `/share work/file1.bin` | share a file (cut into 64 KB chunks, 2 copies of each) |
| `/download file1.bin` | multi-source download (saved in `data_NAME/downloads/`) |
| `/history` | chat history (also in `data_NAME/chat_history.txt`) |
| `/stats` | retransmissions, duplicates, packets dropped by the loss simulation |
| `/loss 0.1` | simulate 10 % packet loss for everything this peer sends |
| `/delay 0.4` | wait 0.4 s before each chunk request (so there is time to kill a peer) |
| `/quit` | leave politely (sends LEAVE). Ctrl+C or `kill -9` = crash |

## Demo script (live demonstration)
1. Start A, B, C, D as above; type `/peers` in each. Chat from two peers.
2. In A: `/share work/file1.bin` and `/share work/file2.bin`.
3. In D: `/files` and `/map file1.bin` (every chunk on 2 peers). In another terminal:
   `for p in A B C D; do echo $p $(ls data_$p/chunks | wc -l); done` (nobody has all 64 chunks of both files).
4. Start a 5th peer E (`./peer --name E --port 5005 --bootstrap 127.0.0.1:5001`): it prints the old chat
   messages and `took over N chunks as my share`.
5. In D: `/delay 0.4`, then `/download file1.bin`. **While it runs press Ctrl+C in B's terminal.**
6. D prints `[failover] B does not answer ...` and `DOWNLOAD OK ... CRC-32 verified`;
   check with `cmp work/file1.bin data_D/downloads/file1.bin`.
7. The other peers print `[-] B crashed` and `[repair] re-created N chunk replicas`.

Reset: delete the folders `data_*` and `work`.

## Design in short
* Discovery: bootstrap peer (JOIN / JOIN_REPLY), then heartbeats every second introduce everybody.
* Chat: one reliable unicast to every peer; per-sender order and no duplicates come from the reliable channel.
* History: a new peer gets the last 50 messages in SYNC_REPLY; message number (sender, n) shows each message once.
* Storage: 64 KB chunks; chunk i on the peers with rank `i mod N` and `(i+1) mod N` in the sorted id list.
* Join: the new peer takes the chunks with `i mod N = its rank`. Leave/crash: the survivors re-create lost copies.
* Download: one thread per source; a source that does not answer within 3 s loses that chunk to another replica.

## Limits (be honest in the viva)
* Discovery needs a bootstrap peer (no LAN broadcast). Tested on one computer with simulated loss, not on several physical computers.
* After joins and repairs some chunks have 3 copies (extra copies are never deleted). With fewer than 3 peers a peer may store a whole file.
* Chat history = last 50 messages, no merging of history after a long disconnection.
* A peer declared dead is ignored until restarted (a restart gets a new id).
* CRC-32 detects damage, not attacks. No congestion control, no encryption. File names must not contain spaces.

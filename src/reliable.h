// reliable.h
// ---------------------------------------------------------------------------
// Channel = TCP-like reliability on top of UDP for ONE remote peer.
// (Selective Repeat, the same algorithm as in the textbook; no congestion control.)
//
//   * a message of any size is cut into packets of <= 1000 bytes
//   * every packet gets a sequence number 1,2,3,...
//   * the receiver ACKs every packet it gets (also duplicates, the old ACK may be lost)
//   * the sender keeps un-ACKed packets and re-sends them when the timer expires
//   * at most WINDOW packets may be in flight (sliding window)
//   * the receiver throws away duplicates, keeps early packets in a buffer and
//     delivers messages strictly in the order they were sent
//   * timeout = 2 * RTT, where RTT is a moving average (same formula as Lab 7 post-lab)
// ---------------------------------------------------------------------------
#pragma once
#include <algorithm>
#include <chrono>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <utility>
#include <string>
#include "protocol.h"

static const int    WINDOW      = 16;     // max packets in flight
static const int    MAX_TRIES   = 20;     // give up on a packet after this many sends
static const double MIN_TIMEOUT = 0.05;   // seconds
static const double MAX_TIMEOUT = 1.0;

inline double now_sec() {
    using namespace std::chrono;
    return duration<double>(steady_clock::now().time_since_epoch()).count();
}

class Channel {
public:
    // raw_send : sends bytes to the remote peer over UDP
    // deliver  : called for every complete message, in order
    Channel(uint32_t my_id, std::function<void(const std::string&)> raw_send,
            std::function<void(uint8_t, const std::string&)> deliver)
        : my_id(my_id), raw_send(raw_send), deliver(deliver) {}

    // ---------------- sending ----------------
    // Queue a message. Big messages are split into several packets (all with the
    // same type; every packet except the last one has the MORE flag).
    void send(uint8_t type, const std::string& data) {
        std::lock_guard<std::mutex> lock(mu);
        size_t pos = 0;
        do {
            std::string piece = data.substr(pos, MAX_PAYLOAD);
            pos += piece.size();
            uint8_t flags = (pos < data.size()) ? FLAG_MORE : 0;
            queue.push_back({type, flags, piece});
        } while (pos < data.size());
        fill_window();
    }

    // An ACK arrived: forget that packet and update the RTT estimate.
    void on_ack(uint32_t seq) {
        std::lock_guard<std::mutex> lock(mu);
        auto it = unacked.find(seq);
        if (it != unacked.end()) {
            if (it->second.tries == 1) {                    // only packets sent once give a clean RTT
                double sample = now_sec() - it->second.first_sent;
                rtt = 0.875 * rtt + 0.125 * sample;
                timeout = std::min(std::max(2 * rtt, MIN_TIMEOUT), MAX_TIMEOUT);
            }
            unacked.erase(it);
        }
        fill_window();
    }

    // Called every 10 ms by the timer thread: re-send packets whose timer expired.
    void tick() {
        std::lock_guard<std::mutex> lock(mu);
        double now = now_sec();
        for (auto it = unacked.begin(); it != unacked.end();) {
            Unacked& u = it->second;
            double wait = std::min(timeout * std::min(u.tries, 4), MAX_TIMEOUT);   // simple back-off
            if (now - u.last_sent < wait) { ++it; continue; }
            if (u.tries >= MAX_TRIES) { it = unacked.erase(it); continue; }        // give up (peer is gone)
            u.tries++;
            u.last_sent = now;
            retransmissions++;
            raw_send(u.bytes);
            ++it;
        }
        fill_window();
    }

    // ---------------- receiving ----------------
    // A data packet arrived: ACK it, drop duplicates, deliver messages in order.
    void on_data(const Packet& p) {
        std::deque<std::pair<uint8_t, std::string>> ready;
        {
            std::lock_guard<std::mutex> lock(mu);
            raw_send(make_packet(ACK, 0, my_id, p.seq, ""));      // always ACK
            if (p.seq < expected || buffer.count(p.seq)) { duplicates++; return; }
            buffer[p.seq] = p;
            while (buffer.count(expected)) {                      // deliver the packets that are in order
                Packet q = buffer[expected];
                buffer.erase(expected);
                expected++;
                partial += q.payload;
                if (!(q.flags & FLAG_MORE)) {                     // last piece -> message complete
                    ready.push_back({q.type, partial});
                    partial.clear();
                }
            }
        }
        for (auto& m : ready) deliver(m.first, m.second);         // outside the lock
    }

    long retransmissions = 0;     // statistics for the report
    long duplicates = 0;

private:
    struct Queued  { uint8_t type; uint8_t flags; std::string payload; };
    struct Unacked { std::string bytes; double first_sent; double last_sent; int tries; };

    // Send queued packets while the window has room. (mutex must be held)
    void fill_window() {
        while (!queue.empty()) {
            uint32_t base = unacked.empty() ? next_seq : unacked.begin()->first;
            if (next_seq - base >= (uint32_t)WINDOW) break;
            Queued q = queue.front();
            queue.pop_front();
            std::string bytes = make_packet(q.type, q.flags, my_id, next_seq, q.payload);
            double now = now_sec();
            unacked[next_seq] = {bytes, now, now, 1};
            next_seq++;
            raw_send(bytes);
        }
    }

    uint32_t my_id;
    std::function<void(const std::string&)> raw_send;
    std::function<void(uint8_t, const std::string&)> deliver;
    std::mutex mu;

    // sender side
    uint32_t next_seq = 1;
    std::deque<Queued> queue;
    std::map<uint32_t, Unacked> unacked;     // sorted by seq, so begin() is the oldest
    double rtt = 0.2;
    double timeout = 0.4;

    // receiver side
    uint32_t expected = 1;
    std::map<uint32_t, Packet> buffer;
    std::string partial;
};

// common.h
// ---------------------------------------------------------------------------
// Settings, global state of ONE peer, printing and the (lossy) UDP send function.
// Every other module includes this file.
// ---------------------------------------------------------------------------
#pragma once
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include "protocol.h"
#include "reliable.h"

using namespace std;

// ============================ settings ============================
static const double HB_INTERVAL   = 1.0;         // send a heartbeat every second
static const double HB_TIMEOUT    = 5.0;         // silent for 5 s -> peer is declared dead
static const double CHUNK_TIMEOUT = 3.0;         // wait at most 3 s for one chunk from one peer
static const int    CHUNK_SIZE    = 64 * 1024;   // 64 KB  (a 2 MB file = 32 chunks)
static const int    REPLICAS      = 2;           // every chunk is stored on 2 peers

// ============================ global state ============================
static uint32_t my_id;
static string   my_name;
static int      my_port;
static int      sockfd;
static string   data_dir;                        // chunks/, downloads/, chat_history.txt
static double   loss = 0.0;                      // simulated packet loss (0.0 - 1.0), for testing
static double   chunk_delay = 0.0;               // extra delay per chunk in a download (for the demo)
static atomic<long> dropped_packets{0};
static atomic<bool> joined{false};
static atomic<bool> synced{false};

static mutex out_mu;                             // so lines from different threads do not mix
static void say(const string& line) {
    lock_guard<mutex> lock(out_mu);
    cout << line << endl;
}

// ---- send UDP bytes (optionally dropping them to simulate a lossy network) ----
static void raw_send_to(const sockaddr_in& addr, const string& bytes) {
    if (loss > 0) {
        static thread_local mt19937 gen(random_device{}());
        if (uniform_real_distribution<double>(0.0, 1.0)(gen) < loss) { dropped_packets++; return; }
    }
    sendto(sockfd, bytes.data(), bytes.size(), 0, (const sockaddr*)&addr, sizeof(addr));
}

// forward declaration (the channel needs it, defined below)
static void handle_message(uint32_t sender, uint8_t type, const string& data);


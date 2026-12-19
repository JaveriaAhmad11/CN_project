// peer.cpp
// ---------------------------------------------------------------------------
// One peer of the serverless UDP group-chat + file-sharing system.
// Every peer runs this same program (no server). Build:  make     Run: ./peer --help
//
// Threads inside one peer
//   receiver thread : reads UDP packets and hands them to the right handler
//   timer thread    : retransmission timers (every 10 ms), heartbeats and failure detection
//   main thread     : reads the commands typed by the user (chat text or /commands)
//   (short-lived threads for repair and for the download workers)
//
// Files of the project
//   protocol.h   packet format + CRC-32                       (see PROTOCOL.md)
//   reliable.h   reliable channel over UDP (seq, ACK, window, retransmission)
//   common.h     settings, global state, lossy UDP send
//   membership.h discovery, JOIN, heartbeat, peer table
//   chat.h       group chat + history
//   storage.h    chunks, chunk map, SYNC_REPLY text format
//   transfer.h   sharing, multi-source download, join takeover, repair
//   peer.cpp     message handler, receiver/timer threads, commands, main (this file)
// ---------------------------------------------------------------------------
#include "common.h"
#include "membership.h"
#include "chat.h"
#include "storage.h"
#include "transfer.h"

// ============================ handling the messages of the peers ============================
static void handle_message(uint32_t sender, uint8_t type, const string& data) {
        if (type == CHAT) {
        chat_receive(sender, data);
    } else if (type == PRIVMSG) {
        private_receive(sender, data);
    } else if (type == SYNC_REQ) {
        send_reliable(sender, SYNC_REPLY, sync_text());
    } else if (type == SYNC_REPLY) {
        parse_sync_text(data);
        synced = true;
    } else if (type == FILE_INFO) {
        parse_sync_text(data);
    } else if (type == HAVE) {
        string name; int idx;
        istringstream in(data);
        if (in >> name >> idx) add_holder(name, idx, sender);
    } else if (type == CHUNK_REQ) {
        string name; int idx; string chunk;
        istringstream in(data);
        if (in >> name >> idx && load_chunk(name, idx, chunk))
            send_reliable(sender, CHUNK_DATA, pack_chunk(name, idx, chunk));
        else
            send_reliable(sender, CHUNK_NACK, data);
    } else if (type == CHUNK_DATA) {
        string name, chunk; int idx;
        if (!unpack_chunk(data, name, idx, chunk)) return;
        lock_guard<mutex> lock(pend_mu);
        auto it = pending.find(make_tuple(sender, name, idx));
        if (it != pending.end() && it->second.status == 0) {
            it->second.status = 1;
            it->second.data = chunk;
            pend_cv.notify_all();
        }
    } else if (type == CHUNK_NACK) {
        string name; int idx;
        istringstream in(data);
        if (!(in >> name >> idx)) return;
        lock_guard<mutex> lock(pend_mu);
        auto it = pending.find(make_tuple(sender, name, idx));
        if (it != pending.end() && it->second.status == 0) {
            it->second.status = 2;
            pend_cv.notify_all();
        }
    } else if (type == CHUNK_PUT) {                       // somebody asks us to store a chunk
        string name, chunk; int idx;
        if (unpack_chunk(data, name, idx, chunk)) store_chunk(name, idx, chunk);
    }
}


// ============================ receiver thread and timer thread ============================
static void handle_packet(const Packet& p, const sockaddr_in& from) {
    if (p.sender == my_id) return;
    if (p.type == JOIN) {
        add_member(p.sender, from, p.payload);
        string reply;                                     // list of members: "id ip port name"
        {
            lock_guard<mutex> lock(mem_mu);
            reply = to_string(my_id) + " 0.0.0.0 " + to_string(my_port) + " " + my_name + "\n";
            for (auto& m : members) {
                char ip[INET_ADDRSTRLEN];
                inet_ntop(AF_INET, &m.second.addr.sin_addr, ip, sizeof(ip));
                reply += to_string(m.first) + " " + ip + " " + to_string(ntohs(m.second.addr.sin_port)) +
                         " " + m.second.name + "\n";
            }
        }
        raw_send_to(from, make_packet(JOIN_REPLY, 0, my_id, 0, reply));
    } else if (p.type == JOIN_REPLY) {
        istringstream in(p.payload);
        string line;
        while (getline(in, line)) {
            istringstream ls(line);
            uint32_t id; string ip, name; int port;
            if (!(ls >> id >> ip >> port >> name)) continue;
            sockaddr_in a = from;                         // the replier itself: use the address we saw
            if (id != p.sender) {
                memset(&a, 0, sizeof(a));
                a.sin_family = AF_INET;
                a.sin_port = htons(port);
                inet_pton(AF_INET, ip.c_str(), &a.sin_addr);
            }
            add_member(id, a, name);
        }
        joined = true;
    } else if (p.type == HEARTBEAT) {
        if (is_alive(p.sender)) touch(p.sender);
        else add_member(p.sender, from, p.payload);       // unknown peer: learn about it
    } else if (p.type == LEAVE) {
        member_gone(p.sender, "left the group");
    } else if (p.type == ACK) {
        touch(p.sender);
        auto ch = get_channel(p.sender);
        if (ch) ch->on_ack(p.seq);
    } else {                                              // every other type is a reliable data packet
        auto ch = get_channel(p.sender);
        if (!ch) return;                                  // not a known member yet
        touch(p.sender);
        ch->on_data(p);
    }
}

static void receiver_loop() {
    char buf[2048];
    while (true) {
        sockaddr_in from;
        socklen_t len = sizeof(from);
        int n = recvfrom(sockfd, buf, sizeof(buf), 0, (sockaddr*)&from, &len);
        if (n <= 0) continue;
        Packet p;
        if (!parse_packet(string(buf, n), p)) continue;   // damaged packet: ignore
        handle_packet(p, from);
    }
}

static void timer_loop() {
    double last_hb = 0;
    while (true) {
        this_thread::sleep_for(chrono::milliseconds(10));
        vector<shared_ptr<Channel>> chans;
        vector<sockaddr_in> addrs;
        vector<uint32_t> silent;
        double now = now_sec();
        {
            lock_guard<mutex> lock(mem_mu);
            for (auto& m : members) {
                chans.push_back(m.second.ch);
                addrs.push_back(m.second.addr);
                if (now - m.second.last_seen > HB_TIMEOUT) silent.push_back(m.first);
            }
        }
        for (auto& c : chans) c->tick();                  // retransmissions
        if (now - last_hb >= HB_INTERVAL) {               // heartbeats
            last_hb = now;
            for (auto& a : addrs) send_heartbeat_to(a);
        }
        for (uint32_t id : silent) member_gone(id, "crashed (no heartbeat)");
    }
}

// ============================ commands typed by the user ============================
static void show_peers() {
    lock_guard<mutex> lock(mem_mu);
    say("Active peers (" + to_string(members.size() + 1) + " including me):");
    say("  " + my_name + " (me)  port " + to_string(my_port));
    for (auto& m : members) {
        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &m.second.addr.sin_addr, ip, sizeof(ip));
        say("  " + m.second.name + "  " + ip + ":" + to_string(ntohs(m.second.addr.sin_port)));
    }
}
static void show_files() {
    lock_guard<mutex> lock(file_mu);
    if (files.empty()) say("No shared files.");
    for (auto& f : files) {
        int mine = my_chunk_count(f.first, f.second.nchunks);
        say("  " + f.first + "  " + to_string(f.second.size) + " bytes, " + to_string(f.second.nchunks) +
            " chunks, I store " + to_string(mine) + " of them");
    }
}
static void show_map(const string& name) {
    int n;
    {
        lock_guard<mutex> lock(file_mu);
        if (!files.count(name)) { say("Unknown file"); return; }
        n = files[name].nchunks;
    }
    for (int i = 0; i < n; i++) {
        string s = "  chunk " + to_string(i) + ":";
        for (uint32_t h : get_holders(name, i)) s += " " + name_of(h);
        say(s);
    }
}
static void show_stats() {
    long retx = 0, dup = 0;
    lock_guard<mutex> lock(mem_mu);
    for (auto& m : members) { retx += m.second.ch->retransmissions; dup += m.second.ch->duplicates; }
    say("retransmissions=" + to_string(retx) + " duplicates_dropped=" + to_string(dup) +
        " packets_dropped_by_loss_simulation=" + to_string(dropped_packets.load()));
}
static void show_history() {
    ifstream f(data_dir + "/chat_history.txt");
    string line;
    while (getline(f, line)) say(line);
}

static void quit_now() {
    string pkt = make_packet(LEAVE, 0, my_id, 0, "");
    vector<sockaddr_in> addrs;
    {
        lock_guard<mutex> lock(mem_mu);
        for (auto& m : members) addrs.push_back(m.second.addr);
    }
    for (int i = 0; i < 3; i++) for (auto& a : addrs) raw_send_to(a, pkt);   // LEAVE is unreliable: send 3 times
    usleep(100000);
    _exit(0);
}

static void usage() {
    cout << "usage: ./peer --name NAME --port PORT [--bootstrap IP:PORT] [--loss 0.1] [--dir FOLDER]\n";
    exit(1);
}

int main(int argc, char** argv) {
    string bootstrap;
    for (int i = 1; i < argc; i++) {
        string a = argv[i];
        if (i + 1 >= argc) usage();
        if (a == "--name") my_name = argv[++i];
        else if (a == "--port") my_port = atoi(argv[++i]);
        else if (a == "--bootstrap") bootstrap = argv[++i];
        else if (a == "--loss") loss = atof(argv[++i]);
        else if (a == "--dir") data_dir = argv[++i];
        else usage();
    }
    if (my_name.empty() || my_port == 0) usage();
    if (data_dir.empty()) data_dir = "data_" + my_name;
    filesystem::create_directories(data_dir + "/chunks");
    filesystem::create_directories(data_dir + "/downloads");
    my_id = random_device{}() | 1;                        // random id (never 0)

    // ---- UDP socket (the same socket() / bind() calls as in Lab 7) ----
    sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in me;
    memset(&me, 0, sizeof(me));
    me.sin_family = AF_INET;
    me.sin_addr.s_addr = htonl(INADDR_ANY);
    me.sin_port = htons(my_port);
    if (bind(sockfd, (sockaddr*)&me, sizeof(me)) < 0) { perror("bind"); return 1; }

    thread(receiver_loop).detach();
    thread(timer_loop).detach();
    say("Peer " + my_name + " started on UDP port " + to_string(my_port) + " (id " + to_string(my_id) + ")");

    // ---- join the group through the bootstrap peer ----
    if (!bootstrap.empty()) {
        size_t colon = bootstrap.find(':');
        sockaddr_in b;
        memset(&b, 0, sizeof(b));
        b.sin_family = AF_INET;
        b.sin_port = htons(atoi(bootstrap.substr(colon + 1).c_str()));
        inet_pton(AF_INET, bootstrap.substr(0, colon).c_str(), &b.sin_addr);
        for (int attempt = 0; attempt < 10 && !joined; attempt++) {     // JOIN is unreliable: repeat it
            raw_send_to(b, make_packet(JOIN, 0, my_id, 0, my_name));
            for (int w = 0; w < 10 && !joined; w++) usleep(100000);
        }
        if (!joined) { say("Could not reach the bootstrap peer."); return 1; }
        sleep(1);                                          // let heartbeats introduce us to everybody
        uint32_t other = live_ids_with_me()[0] == my_id ? live_ids_with_me()[1] : live_ids_with_me()[0];
        for (int attempt = 0; attempt < 5 && !synced; attempt++) {
            send_reliable(other, SYNC_REQ, "");            // ask for the file list + chunk map
            for (int w = 0; w < 20 && !synced; w++) usleep(100000);
        }
        take_share();                                      // File Availability at Joining
    }

    say("Type a message to chat, or /peers /files /map F /share PATH /download F [k] /history /stats /loss P /delay S /quit");

    string line;
    while (getline(cin, line)) {
        if (line.empty()) continue;
        if (line[0] != '/') {                              // plain text = group chat
            chat_send(line);
            continue;
        }
        istringstream in(line);
        string cmd, arg;
        in >> cmd >> arg;
        if (cmd == "/peers") show_peers();
        else if (cmd == "/files") show_files();
        else if (cmd == "/map") show_map(arg);
        else if (cmd == "/share") share_file(arg);
        else if (cmd == "/download") { int k = 0; in >> k; download(arg, k); }
        else if (cmd == "/history") show_history();
        else if (cmd == "/msg") {                           // private message: /msg NAME text...
            string text;
            getline(in, text);
            if (!text.empty() && text[0] == ' ') text.erase(0, 1);
            private_send(arg, text);
        }        else if (cmd == "/stats") show_stats();
        else if (cmd == "/loss") { loss = atof(arg.c_str()); say("simulated loss = " + arg); }
        else if (cmd == "/delay") { chunk_delay = atof(arg.c_str()); say("delay per chunk = " + arg + " s"); }
        else if (cmd == "/quit") quit_now();
        else say("Unknown command");
    }
    while (true) sleep(1000);                              // stdin closed (script mode): keep running
}

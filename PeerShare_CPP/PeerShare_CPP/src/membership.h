// membership.h
// ---------------------------------------------------------------------------
// REQUIREMENT: peer discovery and membership.
// Peer table, JOIN through the bootstrap peer, HEARTBEAT, helper functions to send to peers.
// ---------------------------------------------------------------------------
#pragma once
#include "common.h"

// ============================ membership ============================
struct Member {
    uint32_t id;
    string name;
    sockaddr_in addr;
    double last_seen;
    shared_ptr<Channel> ch;          // reliable channel to this peer
};
static map<uint32_t, Member> members;
static set<uint32_t> dead_ids;       // peers that left/crashed: we ignore them afterwards
static mutex mem_mu;

static bool is_alive(uint32_t id) {
    lock_guard<mutex> lock(mem_mu);
    return members.count(id) > 0;
}
static string name_of(uint32_t id) {
    if (id == my_id) return my_name;
    lock_guard<mutex> lock(mem_mu);
    auto it = members.find(id);
    return it == members.end() ? to_string(id) : it->second.name;
}
static shared_ptr<Channel> get_channel(uint32_t id) {
    lock_guard<mutex> lock(mem_mu);
    auto it = members.find(id);
    return it == members.end() ? nullptr : it->second.ch;
}
static vector<uint32_t> live_ids_with_me() {       // sorted ids of everybody alive, including me
    vector<uint32_t> ids{my_id};
    lock_guard<mutex> lock(mem_mu);
    for (auto& m : members) ids.push_back(m.first);
    sort(ids.begin(), ids.end());
    return ids;
}
static void touch(uint32_t id) {                   // we heard from this peer just now
    lock_guard<mutex> lock(mem_mu);
    auto it = members.find(id);
    if (it != members.end()) it->second.last_seen = now_sec();
}

static void send_heartbeat_to(const sockaddr_in& addr) {
    raw_send_to(addr, make_packet(HEARTBEAT, 0, my_id, 0, my_name));
}

// Add a new peer to the table. Returns true if it was really new.
static bool add_member(uint32_t id, const sockaddr_in& addr, const string& name) {
    if (id == my_id) return false;
    {
        lock_guard<mutex> lock(mem_mu);
        if (dead_ids.count(id) || members.count(id)) return false;
        Member m;
        m.id = id;
        m.name = name;
        m.addr = addr;
        m.last_seen = now_sec();
        m.ch = make_shared<Channel>(my_id,
            [addr](const string& bytes) { raw_send_to(addr, bytes); },          // how to send
            [id](uint8_t type, const string& data) { handle_message(id, type, data); });  // what to do with messages
        members[id] = m;
    }
    say("[+] " + name + " joined the group");
    send_heartbeat_to(addr);                       // tell it right away that we exist
    return true;
}

static void send_reliable(uint32_t id, uint8_t type, const string& data) {
    auto ch = get_channel(id);
    if (ch) ch->send(type, data);
}
static void send_all(uint8_t type, const string& data) {     // "group send" = one unicast per peer
    vector<uint32_t> ids;
    {
        lock_guard<mutex> lock(mem_mu);
        for (auto& m : members) ids.push_back(m.first);
    }
    for (uint32_t id : ids) send_reliable(id, type, data);
}


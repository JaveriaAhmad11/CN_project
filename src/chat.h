// chat.h
// ---------------------------------------------------------------------------
// REQUIREMENT: group chat (+ message history).
// A message is sent to every peer separately through its reliable channel, so messages of one
// sender arrive in order and without duplicates. Every message has a number n (1,2,3.. per sender);
// a new peer receives the last 50 messages in SYNC_REPLY and the pair (sender, n) makes sure that a
// message that is both in the history and received live is shown only once.
// ---------------------------------------------------------------------------
#pragma once
#include "common.h"
#include "membership.h"

static const size_t HISTORY_SIZE = 50;               // messages given to a new peer
struct ChatLine { uint32_t id; uint32_t n; string name; string text; };
static deque<ChatLine> chat_recent;                  // last HISTORY_SIZE messages
static set<pair<uint32_t, uint32_t>> chat_seen;      // (sender id, number) of every message we have
static uint32_t chat_counter = 0;                    // number of my own last message
static mutex chat_mu;
static mutex hist_mu;

static void history_file_add(const string& who, const string& text) {   // history survives in a file
    lock_guard<mutex> lock(hist_mu);
    ofstream f(data_dir + "/chat_history.txt", ios::app);
    time_t t = time(nullptr);
    char stamp[16];
    strftime(stamp, sizeof(stamp), "%H:%M:%S", localtime(&t));
    f << "[" << stamp << "] " << who << ": " << text << "\n";
}

// Remember a message. Returns false if we already had it (duplicate).
static bool chat_record(uint32_t id, uint32_t n, const string& name, const string& text) {
    {
        lock_guard<mutex> lock(chat_mu);
        if (!chat_seen.insert({id, n}).second) return false;
        chat_recent.push_back({id, n, name, text});
        if (chat_recent.size() > HISTORY_SIZE) chat_recent.pop_front();
    }
    history_file_add(name, text);
    return true;
}

static void chat_send(const string& text) {          // plain text typed by the user
    uint32_t n;
    {
        lock_guard<mutex> lock(chat_mu);
        n = ++chat_counter;
    }
    chat_record(my_id, n, my_name, text);
    send_all(CHAT, to_string(n) + " " + text);       // payload: "<n> <text>"
}

static void chat_receive(uint32_t sender, const string& data) {
    size_t sp = data.find(' ');
    if (sp == string::npos) return;
    uint32_t n = strtoul(data.substr(0, sp).c_str(), nullptr, 10);
    string text = data.substr(sp + 1);
    string name = name_of(sender);
    if (chat_record(sender, n, name, text)) say("[" + name + "] " + text);
}

// history lines inside SYNC_REPLY:  "H <sender id> <n> <name> <text>"
static string chat_history_text() {
    lock_guard<mutex> lock(chat_mu);
    string s;
    for (auto& c : chat_recent)
        s += "H " + to_string(c.id) + " " + to_string(c.n) + " " + c.name + " " + c.text + "\n";
    return s;
}
static void chat_parse_history_line(istringstream& ls) {
    uint32_t id, n;
    string name, text;
    if (!(ls >> id >> n >> name)) return;
    getline(ls, text);
    if (!text.empty() && text[0] == ' ') text.erase(0, 1);
    if (chat_record(id, n, name, text)) say("[old] " + name + ": " + text);
}

// private (one-to-one) messages:  /msg NAME text ----
// It is NOT stored in the chat history, so no other peer and no late joiner ever sees it.
static void private_send(const string& to, const string& text) {
    if (text.empty()) { say("usage: /msg NAME TEXT"); return; }
    if (to == my_name) { say("[private] you cannot send a private message to yourself"); return; }
    uint32_t target = 0;
    int found = 0;
    {
        lock_guard<mutex> lock(mem_mu);
        for (auto& m : members)
            if (m.second.name == to) { target = m.first; found++; }
    }
    if (found == 0) { say("[private] no peer named '" + to + "' (see /peers)"); return; }
    if (found > 1)  { say("[private] more than one peer is named '" + to + "'"); return; }
    send_reliable(target, PRIVMSG, text);
    say("[private to " + to + "] " + text);
}
static void private_receive(uint32_t sender, const string& text) {
    say("[private from " + name_of(sender) + "] " + text);
}

//private (one-to-one) messages:  /msg NAME text ----
// It is NOT stored in the chat history, so no other peer and no late joiner ever sees it.
static void private_send(const string& to, const string& text) {
    if (text.empty()) { say("usage: /msg NAME TEXT"); return; }
    if (to == my_name) { say("[private] you cannot send a private message to yourself"); return; }
    uint32_t target = 0;
    int found = 0;
    {
        lock_guard<mutex> lock(mem_mu);
        for (auto& m : members)
            if (m.second.name == to) { target = m.first; found++; }
    }
    if (found == 0) { say("[private] no peer named '" + to + "' (see /peers)"); return; }
    if (found > 1)  { say("[private] more than one peer is named '" + to + "'"); return; }
    send_reliable(target, PRIVMSG, text);
    say("[private to " + to + "] " + text);
}
static void private_receive(uint32_t sender, const string& text) {
    say("[private from " + name_of(sender) + "] " + text);
}
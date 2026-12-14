// storage.h
// ---------------------------------------------------------------------------
// REQUIREMENT: distributed file storage.
// Files, 64 KB chunks on disk, the chunk map (which peer stores which chunk), the text format of
// SYNC_REPLY (file list + chunk map + chat history) and the chunk message format.
// ---------------------------------------------------------------------------
#pragma once
#include "common.h"
#include "membership.h"
#include "chat.h"

// ============================ files and chunks ============================
struct FileInfo {
    string name;
    uint64_t size = 0;
    int nchunks = 0;
    uint32_t crc = 0;            // CRC-32 of the whole file (integrity check after download)
};
static map<string, FileInfo> files;                          // name -> info
static map<string, map<int, set<uint32_t>>> holders;         // name -> chunk -> ids of peers storing it
static mutex file_mu;

static string chunk_path(const string& name, int idx) {
    return data_dir + "/chunks/" + name + "_" + to_string(idx) + ".chunk";
}
static bool has_chunk(const string& name, int idx) {
    return filesystem::exists(chunk_path(name, idx));
}
static bool load_chunk(const string& name, int idx, string& data) {
    ifstream f(chunk_path(name, idx), ios::binary);
    if (!f) return false;
    data.assign(istreambuf_iterator<char>(f), istreambuf_iterator<char>());
    return true;
}
static int my_chunk_count(const string& name, int n) {
    int c = 0;
    for (int i = 0; i < n; i++) if (has_chunk(name, i)) c++;
    return c;
}
static bool add_file(const FileInfo& fi) {                   // true if the file was not known before
    lock_guard<mutex> lock(file_mu);
    if (files.count(fi.name)) return false;
    files[fi.name] = fi;
    return true;
}
static void add_holder(const string& name, int idx, uint32_t id) {
    lock_guard<mutex> lock(file_mu);
    holders[name][idx].insert(id);
}
static set<uint32_t> get_holders(const string& name, int idx) {
    lock_guard<mutex> lock(file_mu);
    return holders[name][idx];
}

// Save a chunk on disk and tell everybody that we now store it.
static void store_chunk(const string& name, int idx, const string& data) {
    ofstream f(chunk_path(name, idx), ios::binary);
    f.write(data.data(), data.size());
    f.close();
    add_holder(name, idx, my_id);
    send_all(HAVE, name + " " + to_string(idx));
}

// Message texts: "F name size nchunks crc"  (file info)   "M name idx id id ..."  (chunk map)
static string sync_text() {
    lock_guard<mutex> lock(file_mu);
    string s;
    for (auto& f : files)
        s += "F " + f.second.name + " " + to_string(f.second.size) + " " +
             to_string(f.second.nchunks) + " " + to_string(f.second.crc) + "\n";
    for (auto& fm : holders)
        for (auto& cm : fm.second) {
            if (cm.second.empty()) continue;
            s += "M " + fm.first + " " + to_string(cm.first);
            for (uint32_t id : cm.second) s += " " + to_string(id);
            s += "\n";
        }
    return s + chat_history_text();                  // + the last chat messages
}
static void parse_sync_text(const string& text) {
    istringstream in(text);
    string line;
    while (getline(in, line)) {
        istringstream ls(line);
        string kind;
        ls >> kind;
        if (kind == "F") {
            FileInfo fi;
            ls >> fi.name >> fi.size >> fi.nchunks >> fi.crc;
            if (add_file(fi)) say("[file] new shared file: " + fi.name);
        } else if (kind == "M") {
            string name; int idx; uint32_t id;
            ls >> name >> idx;
            while (ls >> id) add_holder(name, idx, id);
        } else if (kind == "H") {
            chat_parse_history_line(ls);
        }
    }
}

// Message "name idx\n" + bytes   (used by CHUNK_DATA and CHUNK_PUT)
static string pack_chunk(const string& name, int idx, const string& data) {
    return name + " " + to_string(idx) + "\n" + data;
}
static bool unpack_chunk(const string& payload, string& name, int& idx, string& data) {
    size_t nl = payload.find('\n');
    if (nl == string::npos) return false;
    istringstream hs(payload.substr(0, nl));
    if (!(hs >> name >> idx)) return false;
    data = payload.substr(nl + 1);
    return true;
}


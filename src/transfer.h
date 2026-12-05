// transfer.h
// ---------------------------------------------------------------------------
// REQUIREMENTS: reliable chunk transfer, replica placement, file availability at joining,
// multi-source download, fault tolerance.
//   request_chunk / fetch_any : ask other peers for one chunk
//   member_gone / repair_once : a peer left or crashed -> re-create the lost replicas
//   take_share                : a new peer takes over its share of the chunks
//   share_file                : cut a file into chunks and place every chunk on 2 peers
//   download                  : multi-source download with failover
// ---------------------------------------------------------------------------
#pragma once
#include "common.h"
#include "membership.h"
#include "storage.h"

// ============================ asking a peer for one chunk ============================
struct Pending { int status = 0; string data; };             // status: 0 waiting, 1 ok, 2 nack
static map<tuple<uint32_t, string, int>, Pending> pending;   // (peer, file, chunk) -> answer
static mutex pend_mu;
static condition_variable pend_cv;

// Returns 1 = got the chunk (in `data`), 2 = peer does not have it, 0 = timeout / peer dead
static int request_chunk(uint32_t src, const string& name, int idx, string& data) {
    auto key = make_tuple(src, name, idx);
    {
        lock_guard<mutex> lock(pend_mu);
        pending[key] = Pending();
    }
    send_reliable(src, CHUNK_REQ, name + " " + to_string(idx));
    double end = now_sec() + CHUNK_TIMEOUT;
    int status = 0;
    unique_lock<mutex> lk(pend_mu);
    while (true) {
        status = pending[key].status;
        if (status != 0 || now_sec() >= end || !is_alive(src)) break;
        pend_cv.wait_for(lk, chrono::milliseconds(100));
    }
    if (status == 1) data = pending[key].data;
    pending.erase(key);
    return status;
}

// Get one chunk from any live peer that stores it, and keep a copy.
static bool fetch_any(const string& name, int idx) {
    for (uint32_t h : get_holders(name, idx)) {
        if (h == my_id || !is_alive(h)) continue;
        string data;
        if (request_chunk(h, name, idx, data) == 1) {
            store_chunk(name, idx, data);
            return true;
        }
    }
    return false;
}

// ============================ a peer left or crashed ============================
static void request_repair();

static void member_gone(uint32_t id, const string& reason) {
    string name;
    {
        lock_guard<mutex> lock(mem_mu);
        auto it = members.find(id);
        if (it == members.end()) return;
        name = it->second.name;
        members.erase(it);
        dead_ids.insert(id);
    }
    {
        lock_guard<mutex> lock(file_mu);                  // it no longer stores anything
        for (auto& fm : holders)
            for (auto& cm : fm.second) cm.second.erase(id);
    }
    say("[-] " + name + " " + reason);
    request_repair();
}

// Re-create lost replicas so that every chunk is stored on REPLICAS live peers again.
static void repair_once() {
    vector<uint32_t> ids = live_ids_with_me();
    size_t want = min((size_t)REPLICAS, ids.size());
    vector<FileInfo> list;
    {
        lock_guard<mutex> lock(file_mu);
        for (auto& f : files) list.push_back(f.second);
    }
    int fixed = 0, lost = 0;
    for (auto& f : list) {
        for (int idx = 0; idx < f.nchunks; idx++) {
            set<uint32_t> h = get_holders(f.name, idx);
            if (h.empty()) { lost++; continue; }          // nobody has it any more (cannot repair)
            if (h.size() >= want) continue;               // healthy
            vector<uint32_t> candidates;                  // live peers that do not store it yet
            for (uint32_t id : ids) if (!h.count(id)) candidates.push_back(id);
            if (candidates.empty()) continue;
            uint32_t chosen = candidates[idx % candidates.size()];   // spread the work over all candidates
            if (chosen == my_id && fetch_any(f.name, idx)) fixed++;
        }
    }
    if (fixed) say("[repair] re-created " + to_string(fixed) + " chunk replicas");
    if (lost)  say("[repair] WARNING: " + to_string(lost) + " chunks are lost");
}
static atomic<bool> repairing{false};
static void request_repair() {
    if (repairing.exchange(true)) return;                 // a repair is already running
    thread([] {
        this_thread::sleep_for(chrono::milliseconds(500));   // let the other peers notice the same event
        repair_once();
        repairing = false;
    }).detach();
}

// A new peer takes over its share of the chunks: chunk i belongs to the peer whose rank
// (position in the sorted id list) is  i mod N.
static void take_share() {
    vector<uint32_t> ids = live_ids_with_me();
    int n = ids.size();
    int rank = find(ids.begin(), ids.end(), my_id) - ids.begin();
    vector<FileInfo> list;
    {
        lock_guard<mutex> lock(file_mu);
        for (auto& f : files) list.push_back(f.second);
    }
    int taken = 0;
    for (auto& f : list)
        for (int idx = 0; idx < f.nchunks; idx++)
            if (idx % n == rank && !has_chunk(f.name, idx) && fetch_any(f.name, idx)) taken++;
    say("[join] took over " + to_string(taken) + " chunks as my share");
}

// ============================ sharing a file ============================
static void share_file(const string& path) {
    ifstream f(path, ios::binary);
    if (!f) { say("Cannot open " + path); return; }
    string data((istreambuf_iterator<char>(f)), istreambuf_iterator<char>());
    FileInfo fi;
    fi.name = filesystem::path(path).filename().string();
    fi.size = data.size();
    fi.nchunks = (data.size() + CHUNK_SIZE - 1) / CHUNK_SIZE;
    fi.crc = crc32(data);
    if (!add_file(fi)) { say("A file with this name is already shared"); return; }
    if (fi.size < 2 * 1024 * 1024) say("Warning: the project asks for files of at least 2 MB");

    // 1) tell everybody that the file exists
    send_all(FILE_INFO, "F " + fi.name + " " + to_string(fi.size) + " " +
                        to_string(fi.nchunks) + " " + to_string(fi.crc) + "\n");

    // 2) cut it into chunks and send every chunk to its 2 holders (chunk i -> ranks i and i+1 mod N)
    vector<uint32_t> ids = live_ids_with_me();
    int n = ids.size();
    int r = min(REPLICAS, n);
    int local = 0;
    for (int idx = 0; idx < fi.nchunks; idx++) {
        string chunk = data.substr((size_t)idx * CHUNK_SIZE, CHUNK_SIZE);
        for (int k = 0; k < r; k++) {
            uint32_t holder = ids[(idx + k) % n];
            if (holder == my_id) { store_chunk(fi.name, idx, chunk); local++; }
            else send_reliable(holder, CHUNK_PUT, pack_chunk(fi.name, idx, chunk));
        }
    }
    say("Shared " + fi.name + ": " + to_string(fi.nchunks) + " chunks, each on " + to_string(r) +
        " peers (I keep " + to_string(local) + " of them)");
}

// ============================ multi-source download ============================
// One worker thread per source peer. Workers take chunks from a shared "still needed" list.
// If a source dies / times out, its chunk becomes free again and a worker of another
// replica takes it over.  At the end the whole file is checked with its CRC-32.
static void download(const string& name, int max_sources) {
    FileInfo fi;
    map<int, set<uint32_t>> hold;                         // our own copy of the chunk map
    {
        lock_guard<mutex> lock(file_mu);
        if (!files.count(name)) { say("Unknown file: " + name); return; }
        fi = files[name];
        hold = holders[name];
    }
    int n = fi.nchunks;
    double start = now_sec();
    vector<string> got(n);
    vector<bool> have(n, false), busy(n, false);
    int done = 0, local = 0;
    map<uint32_t, int> used;                              // chunks delivered by each source
    mutex mu;

    for (int i = 0; i < n; i++)                           // chunks that we store ourselves
        if (load_chunk(name, i, got[i])) { have[i] = true; done++; local++; }

    set<uint32_t> src_set;                                // peers that store chunks we still need
    for (int i = 0; i < n; i++)
        if (!have[i]) for (uint32_t h : hold[i]) if (h != my_id && is_alive(h)) src_set.insert(h);
    vector<uint32_t> sources(src_set.begin(), src_set.end());
    if (max_sources > 0 && (int)sources.size() > max_sources) sources.resize(max_sources);

    string names;
    map<uint32_t, string> peer_name;                      // remember names (a crashed peer disappears from the table)
    for (uint32_t s : sources) { peer_name[s] = name_of(s); names += peer_name[s] + " "; }
    say("Downloading " + name + ": " + to_string(local) + "/" + to_string(n) +
        " chunks are local, the rest from " + to_string(sources.size()) + " peers: " + names);

    auto worker = [&](uint32_t src) {
        int fails = 0;
        string src_name = name_of(src);                   // (the peer may be removed from the table later)
        while (true) {
            int idx = -1;
            bool anything_left = false;
            {
                lock_guard<mutex> lock(mu);
                if (done == n || !is_alive(src)) return;
                for (int i = 0; i < n; i++) {
                    if (have[i] || !hold[i].count(src)) continue;
                    anything_left = true;
                    if (!busy[i]) { idx = i; busy[i] = true; break; }
                }
            }
            if (!anything_left) return;                   // nothing more this source can give
            if (idx < 0) { this_thread::sleep_for(chrono::milliseconds(50)); continue; }

            if (chunk_delay > 0) this_thread::sleep_for(chrono::duration<double>(chunk_delay));
            string data;
            int status = request_chunk(src, name, idx, data);

            lock_guard<mutex> lock(mu);
            busy[idx] = false;                            // free the chunk again
            if (status == 1) {
                fails = 0;
                if (!have[idx]) { got[idx] = data; have[idx] = true; done++; used[src]++; }
            } else if (status == 2) {
                hold[idx].erase(src);                     // that peer does not really have it
            } else {                                      // timeout: the source does not answer
                say("  [failover] " + src_name + " does not answer, chunk " + to_string(idx) +
                    " goes back to the list for another replica");
                hold[idx].erase(src);                     // never ask this source for this chunk again
                if (++fails >= 2) return;                 // drop this source
            }
        }
    };
    vector<thread> workers;
    for (uint32_t s : sources) workers.emplace_back(worker, s);
    for (auto& t : workers) t.join();

    if (done < n) { say("DOWNLOAD FAILED: only " + to_string(done) + "/" + to_string(n) + " chunks"); return; }
    string all;
    for (auto& c : got) all += c;
    if (crc32(all) != fi.crc) { say("DOWNLOAD FAILED: CRC-32 of the whole file does not match"); return; }
    string out = data_dir + "/downloads/" + name;
    ofstream(out, ios::binary).write(all.data(), all.size());

    char line[200];
    snprintf(line, sizeof(line), "DOWNLOAD OK: %s in %.2f s, CRC-32 verified, saved to %s",
             name.c_str(), now_sec() - start, out.c_str());
    say(line);
    string summary = "  chunks per source: local=" + to_string(local);
    for (auto& u : used) summary += ", " + peer_name[u.first] + "=" + to_string(u.second);
    say(summary);
}


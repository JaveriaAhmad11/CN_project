# plot_results.py - makes the graphs of the report from the CSV files in results/
# usage:  python3 scripts/plot_results.py        (needs matplotlib)
import csv
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

def read(name):
    with open("results/" + name) as f:
        return list(csv.DictReader(f))

# 1) download time vs loss (average of the trials, bars show min..max)
rows = read("download_vs_loss.csv")
losses = sorted({int(r["loss_percent"]) for r in rows})
avg, lo, hi = [], [], []
for l in losses:
    v = [float(r["seconds"]) for r in rows if int(r["loss_percent"]) == l]
    avg.append(sum(v) / len(v)); lo.append(sum(v) / len(v) - min(v)); hi.append(max(v) - sum(v) / len(v))
plt.figure(figsize=(6, 4))
plt.errorbar(losses, avg, yerr=[lo, hi], marker="o", capsize=4, color="black")
plt.xlabel("Packet loss (%)"); plt.ylabel("Download time (s)")
plt.title("Download of a 2 MB file vs packet loss"); plt.grid(True, alpha=0.3); plt.tight_layout()
plt.savefig("results/download_vs_loss.png", dpi=150); plt.close()

# 2) chat: retransmissions and time vs loss
rows = read("chat_vs_loss.csv")
x = [int(r["loss_percent"]) for r in rows]
fig, ax = plt.subplots(1, 2, figsize=(9, 3.6))
ax[0].bar([str(v) for v in x], [int(r["retransmissions_at_A"]) for r in rows], color="gray", edgecolor="black")
ax[0].set_xlabel("Packet loss (%)"); ax[0].set_ylabel("Retransmissions by sender A"); ax[0].set_title("100 chat messages: retransmissions")
ax[1].plot(x, [float(r["seconds"]) for r in rows], marker="o", color="black")
ax[1].set_xlabel("Packet loss (%)"); ax[1].set_ylabel("Seconds until all 3 receivers have all 100"); ax[1].set_title("Chat delivery time")
for a in ax: a.grid(True, alpha=0.3)
plt.tight_layout(); plt.savefig("results/chat_vs_loss.png", dpi=150); plt.close()

# 3) crash during download
rows = read("crash_recovery.csv")
means = []
for c in ["no_crash", "crash"]:
    v = [float(r["seconds"]) for r in rows if r["case"] == c]
    means.append(sum(v) / len(v))
plt.figure(figsize=(5, 4))
plt.bar(["no crash", "one source killed"], means, color="gray", edgecolor="black")
for i, m in enumerate(means): plt.text(i, m + 0.05, "%.2f s" % m, ha="center")
plt.ylabel("Download time (s)"); plt.title("Download with a source peer killed mid-transfer")
plt.tight_layout(); plt.savefig("results/crash_recovery.png", dpi=150); plt.close()

# 4) chunks stored per peer
rows = read("storage.csv")
names = [r["peer"] for r in rows]
plt.figure(figsize=(5, 4))
plt.bar(names, [int(r["file1_chunks"]) for r in rows], color="gray", edgecolor="black")
plt.axhline(32, color="black", linestyle="--"); plt.text(-0.4, 32.5, "all 32 chunks = complete file")
plt.ylim(0, 38); plt.ylabel("Chunks of file1.bin stored"); plt.title("Chunk storage per peer (4 peers, 2 replicas)")
plt.tight_layout(); plt.savefig("results/storage.png", dpi=150); plt.close()
print("graphs saved in results/")

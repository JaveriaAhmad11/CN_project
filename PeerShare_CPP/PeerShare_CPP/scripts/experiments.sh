#!/bin/bash
# experiments.sh - measurements for the report. Run from the project folder:  bash scripts/experiments.sh
# Writes CSV files into results/ ; then run  python3 scripts/plot_results.py  for the graphs.
source scripts/lib.sh
WORK=work_exp
mkdir -p results
TRIALS=3

new_cluster() {            # 4 peers A B C D, then A shares file1.bin and file2.bin
    stop_all; PID=(); FD=()
    rm -rf $WORK; mkdir -p $WORK
    head -c 2097152 /dev/urandom > $WORK/file1.bin
    head -c 2097152 /dev/urandom > $WORK/file2.bin
    start_peer A 5101; sleep 0.5
    start_peer B 5102 5101; start_peer C 5103 5101; start_peer D 5104 5101
    sleep 3
    cmd A "/share $WORK/file1.bin"; cmd A "/share $WORK/file2.bin"; sleep 4
}
set_loss() { for p in A B C D; do cmd $p "/loss $1"; done; }
last_time() { grep "DOWNLOAD OK" $WORK/log_D.txt | tail -1 | sed 's/.* in \([0-9.]*\) s.*/\1/'; }

# ---------- E1: download time vs packet loss ----------
echo "E1: download time vs loss"
echo "loss_percent,trial,seconds" > results/download_vs_loss.csv
new_cluster
n=0
for loss in 0 5 10 20; do
    set_loss $(echo "$loss/100" | bc -l)
    for t in $(seq 1 $TRIALS); do
        n=$((n+1)); cmd D "/download file1.bin"
        wait_count D "DOWNLOAD OK" $n 120
        echo "$loss,$t,$(last_time)" | tee -a results/download_vs_loss.csv
    done
done
set_loss 0

# ---------- E2: chat, 100 messages from A, vs loss ----------
echo "E2: chat under loss"
echo "loss_percent,all_in_order,seconds,retransmissions_at_A" > results/chat_vs_loss.csv
for loss in 0 5 10 20; do
    new_cluster
    set_loss $(echo "$loss/100" | bc -l)
    start=$(date +%s.%N)
    for i in $(seq 1 100); do cmd A "m$i"; done
    wait_count D "^\[A\] m" 100 60; wait_count C "^\[A\] m" 100 60; wait_count B "^\[A\] m" 100 60
    secs=$(echo "$(date +%s.%N) - $start" | bc -l)
    ok=1
    for p in B C D; do
        got=$(grep -o "^\[A\] m[0-9]*" $WORK/log_$p.txt | sed 's/.*m//' | tr '\n' ' ')
        [ "$got" = "$(seq -s ' ' 1 100) " ] || ok=0
    done
    cmd A "/stats"; sleep 1
    retx=$(grep "retransmissions=" $WORK/log_A.txt | tail -1 | sed 's/retransmissions=\([0-9]*\).*/\1/')
    printf "%s,%s,%.2f,%s\n" $loss $ok $secs $retx | tee -a results/chat_vs_loss.csv
done

# ---------- E3: download with and without a crash of a source ----------
echo "E3: crash during download"
echo "case,trial,seconds" > results/crash_recovery.csv
for t in $(seq 1 $TRIALS); do
    for c in no_crash crash; do
        new_cluster
        cmd D "/delay 0.1"
        cmd D "/download file2.bin"
        if [ $c = crash ]; then sleep 0.5; crash B; fi
        wait_count D "DOWNLOAD OK" 1 60
        echo "$c,$t,$(last_time)" | tee -a results/crash_recovery.csv
    done
done

# ---------- E4: how many chunks does every peer store (32 chunks per file, 2 replicas) ----------
echo "E4: storage"
new_cluster
echo "peer,file1_chunks,file2_chunks" > results/storage.csv
for p in A B C D; do cmd $p "/files"; done; sleep 1
for p in A B C D; do
    a=$(grep "file1.bin" $WORK/log_$p.txt | grep "I store" | sed 's/.*I store \([0-9]*\) of.*/\1/')
    b=$(grep "file2.bin" $WORK/log_$p.txt | grep "I store" | sed 's/.*I store \([0-9]*\) of.*/\1/')
    echo "$p,$a,$b" | tee -a results/storage.csv
done
stop_all
echo "done: see results/*.csv"

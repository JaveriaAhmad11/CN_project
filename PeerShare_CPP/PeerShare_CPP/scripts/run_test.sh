#!/bin/bash
# run_test.sh - ONE command that starts real peers on this computer (separate processes talking over UDP),
# runs every requirement of the project and prints PASS / FAIL.
#   usage (from the project folder):   make && bash scripts/run_test.sh
source scripts/lib.sh
WORK=work_test
rm -rf $WORK; mkdir -p $WORK
head -c 2097152 /dev/urandom > $WORK/file1.bin        # two shared files of 2 MB
head -c 2097152 /dev/urandom > $WORK/file2.bin
fail=0
check() { if [ "$2" = "0" ]; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }

echo "== 1. DISCOVERY AND MEMBERSHIP: 4 peers, A is the bootstrap peer"
start_peer A 5001; sleep 0.5
start_peer B 5002 5001; start_peer C 5003 5001; start_peer D 5004 5001
sleep 3
for p in A B C D; do cmd $p "/peers"; done; sleep 1
ok=0; for p in A B C D; do grep -q "Active peers (4" $WORK/log_$p.txt || ok=1; done
check "[discovery] every peer sees the 3 others" $ok

echo "== 2. GROUP CHAT with 10% packet loss"
for p in A B C D; do cmd $p "/loss 0.1"; done
for i in $(seq 1 30); do cmd A "msg-$i"; done
sleep 6
ok=0
for p in B C D; do
    got=$(grep -o "^\[A\] msg-[0-9]*" $WORK/log_$p.txt | sed 's/.*msg-//' | tr '\n' ' ')
    [ "$got" = "$(seq -s ' ' 1 30) " ] || ok=1
done
check "[chat + reliable UDP] B,C,D got messages 1..30 in order, once each (10% loss)" $ok
for p in A B C D; do cmd $p "/loss 0"; done

echo "== 3. DISTRIBUTED FILE STORAGE: two 2 MB files, 64 KB chunks, 2 copies of every chunk"
cmd A "/share $WORK/file1.bin"; cmd A "/share $WORK/file2.bin"; sleep 4
r=0; chunk_report file1.bin A B C D || r=1; chunk_report file2.bin A B C D || r=1
check "[storage] every chunk of both files on >= 2 peers and no peer stores a complete file" $r

echo "== 4. FILE AVAILABILITY AT JOINING: peer E joins later (and chat sent during the join)"
start_peer E 5005 5001; sleep 0.3; cmd A "live-message"
wait_log E "took over" 20; check "[join] E received the file list and took over chunks" $?
grep -q "took over 0 chunks" $WORK/log_E.txt && check "[join] E took over more than 0 chunks" 1
old=$(grep -c "^\[old\] A: msg-" $WORK/log_E.txt); uniq=$(grep -o "msg-[0-9]*" $WORK/log_E.txt | sort -u | wc -l)
[ "$old" = "30" ] && [ "$uniq" = "30" ]; check "[history] E received the 30 old chat messages, each once" $?
n=$(grep -c "live-message" $WORK/log_E.txt); [ "$n" = "1" ]; check "[history] a message sent while E was joining appears exactly once" $?
echo "    chunk distribution after E joined:"
chunk_report file1.bin A B C D E; chunk_report file2.bin A B C D E

echo "== 5. MULTI-SOURCE DOWNLOAD with 10% loss"
cmd D "/loss 0.1"; for p in A B C E; do cmd $p "/loss 0.1"; done
cmd D "/download file1.bin"
wait_count D "DOWNLOAD OK" 1 60; check "[download] file1 finished (10% loss)" $?
cmp -s $WORK/file1.bin $WORK/data_D/downloads/file1.bin; check "[integrity] downloaded file1 is identical to the original" $?
n=$(grep "chunks per source" $WORK/log_D.txt | tail -1 | grep -o "=" | wc -l)
[ "$n" -ge 3 ]; check "[download] chunks came from at least 2 different peers (plus local)" $?
for p in A B C D E; do cmd $p "/loss 0"; done

echo "== 6. FAULT TOLERANCE: a source peer is killed in the middle of a download"
cmd D "/delay 0.4"
cmd D "/download file2.bin"; sleep 0.8
crash B
wait_count D "DOWNLOAD OK" 2 60; check "[fault tolerance] file2 finished although B was killed" $?
grep -q "failover" $WORK/log_D.txt; check "[fault tolerance] D switched to another replica (failover message)" $?
cmp -s $WORK/file2.bin $WORK/data_D/downloads/file2.bin; check "[integrity] file2 identical after the crash" $?
wait_log A "B crashed" 15; check "[membership] A detected the crash of B (heartbeat)" $?
wait_any "\[repair\] re-created" 20; check "[repair] the survivors re-created the lost chunk replicas" $?
sleep 8
echo "    chunk distribution of the surviving peers A C D E:"
r=0; chunk_report file1.bin A C D E || r=1; chunk_report file2.bin A C D E || r=1
check "[repair] every chunk is stored on >= 2 live peers again" $r

stop_all
echo; [ $fail = 0 ] && echo "ALL TESTS PASSED" || echo "SOME TESTS FAILED (see work_test/log_*.txt)"
exit $fail

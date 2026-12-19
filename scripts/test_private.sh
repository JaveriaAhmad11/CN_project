#!/bin/bash
# test_private.sh - tests PRIVATE (one-to-one) messages with real peers on ONE computer.
#   usage (from the project folder):   make && bash scripts/test_private.sh
source scripts/lib.sh
WORK=work_private
rm -rf $WORK; mkdir -p $WORK
fail=0
check() { if [ "$2" = "0" ]; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }

start_peer A 5001; sleep 0.5
start_peer B 5002 5001; start_peer C 5003 5001
sleep 3

echo "== 1. A sends a private message to B; C must not see it"
cmd A "/msg B hello B this is secret"; sleep 1
grep -q "^\[private from A\] hello B this is secret" $WORK/log_B.txt; check "B received the private message" $?
grep -q "^\[private to B\] hello B this is secret" $WORK/log_A.txt;   check "A printed the [private to B] confirmation" $?
! grep -q "secret" $WORK/log_C.txt;                                    check "C (third peer) did not see it" $?
! grep -q "secret" $WORK/data_C/chat_history.txt 2>/dev/null;          check "C did not store it in its history file" $?

echo "== 2. B answers privately"
cmd B "/msg A got it, thanks"; sleep 1
grep -q "^\[private from B\] got it, thanks" $WORK/log_A.txt;          check "A received B's private reply" $?

echo "== 3. error cases"
cmd A "/msg Zoe hi"; cmd A "/msg A hi me"; cmd A "/msg B"; sleep 1
grep -q "no peer named 'Zoe'" $WORK/log_A.txt;       check "unknown name gives an error" $?
grep -q "cannot send a private message to yourself" $WORK/log_A.txt; check "message to yourself is refused" $?
grep -q "usage: /msg NAME TEXT" $WORK/log_A.txt;     check "empty text gives the usage line" $?

echo "== 4. group chat still works (not affected)"
cmd A "group-hello"; sleep 1
for p in B C; do grep -q "^\[A\] group-hello" $WORK/log_$p.txt; check "$p got the group message" $?; done

echo "== 5. 10 private messages under 20% packet loss: all arrive, in order, once each"
for p in A B C; do cmd $p "/loss 0.2"; done
for i in $(seq 1 10); do cmd A "/msg B pm-$i"; done
sleep 8
got=$(grep -o "^\[private from A\] pm-[0-9]*" $WORK/log_B.txt | sed 's/.*pm-//' | tr '\n' ' ')
[ "$got" = "$(seq -s ' ' 1 10) " ]; check "B got pm-1..pm-10 in order, each once" $?
! grep -q "pm-" $WORK/log_C.txt;     check "C saw none of them" $?
for p in A B C; do cmd $p "/loss 0"; done

echo "== 6. a late joiner D must not receive any private message, but still gets the group history"
start_peer D 5004 5001
wait_log D "took over" 20; check "D joined" $?
cmd D "/history"; sleep 1
! grep -q "secret\|pm-\|got it" $WORK/log_D.txt $WORK/data_D/chat_history.txt; check "D received no private message in its history" $?
grep -q "^\[old\] A: group-hello" $WORK/log_D.txt; check "D did get the group history" $?
cmd D "/msg C welcome C"; sleep 1
grep -q "^\[private from D\] welcome C" $WORK/log_C.txt; check "D -> C private message works" $?

stop_all
echo; [ $fail = 0 ] && echo "ALL PRIVATE-MESSAGE TESTS PASSED" || echo "SOME TESTS FAILED (see work_private/log_*.txt)"
exit $fail
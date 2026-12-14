#!/bin/bash
# creates two random 2 MB files (the project needs at least two files of >= 2 MB)
mkdir -p work
head -c 2097152 /dev/urandom > work/file1.bin
head -c 2097152 /dev/urandom > work/file2.bin
echo "created work/file1.bin and work/file2.bin (2 MB each)"

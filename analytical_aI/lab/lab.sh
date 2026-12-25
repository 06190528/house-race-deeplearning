#!/bin/bash
# Windows の work_lab で実験スクリプトを動かす道具(Macから使う)
#   lab.sh run <手元の.py> <ログ名> [引数...]  送って裏で起動(ssh が切れても続く)。スレッドは OMP_NUM_THREADS=3
#   lab.sh log <ログ名> [行数]                 ログの末尾。終わると EXIT <番号> が付く
#   lab.sh st                                  空きメモリ・動いている実験
set -euo pipefail
W=C:/Users/meisn/mac-storage/house-race-deeplearning/work_lab
case $1 in
run) f=$2; n=$3; shift 3; b=$(basename "$f"); t=$(mktemp)
 printf '@echo off\r\ncd /d C:\\Users\\meisn\\mac-storage\\house-race-deeplearning\\work_lab\r\nset PYTHONUTF8=1\r\nset OMP_NUM_THREADS=3\r\nset OPENBLAS_NUM_THREADS=3\r\nstart /b /wait /belownormal "" ..\\.venv-win\\Scripts\\python.exe -u -W ignore %s %s > logs\\%s.out 2>&1\r\necho EXIT %%errorlevel%% >> logs\\%s.out\r\n' "$b" "$*" "$n" "$n" > "$t"
 scp -q "$f" kenkyu-server:$W/$b; scp -q "$t" kenkyu-server:$W/wx_$n.cmd; rm "$t"
 ssh kenkyu-server "powershell -NoProfile -ExecutionPolicy Bypass -File $W/../work_mr/go.ps1 C:\\Users\\meisn\\mac-storage\\house-race-deeplearning\\work_lab\\wx_$n.cmd";;
log) ssh kenkyu-server "powershell -NoProfile -Command \"[Console]::OutputEncoding=[Text.Encoding]::UTF8; Get-Content -Encoding UTF8 $W/logs/$2.out -Tail ${3:-30}\"";;
st) ssh kenkyu-server "powershell -NoProfile -ExecutionPolicy Bypass -File C:/Users/meisn/mac-storage/_winbox/hr_status.ps1" | grep -v 'Ready\|crawl\|live_odds\|capture';;
esac

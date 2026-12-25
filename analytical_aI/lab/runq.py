"""train.py を順番に流す。python queue.py <一覧ファイル>  1行 = train.py の引数。空きメモリ2.2GB未満なら待つ"""
import ctypes, subprocess, sys, time
class M(ctypes.Structure): _fields_ = [("l", ctypes.c_ulong), ("p", ctypes.c_ulong)] + [(n, ctypes.c_ulonglong) for n in "tabcdef"]
def free():
    m = M(); m.l = ctypes.sizeof(M); ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m)); return m.a / 2**30
for line in open(sys.argv[1], encoding="utf-8").read().splitlines():
    if not line.strip() or line[0] == "#": continue
    while free() < 2.2: print("空きメモリ待ち", round(free(), 1), flush=True); time.sleep(30)
    print(">>", line, time.strftime("%H:%M"), flush=True); r = subprocess.run([sys.executable, "-u", "-W", "ignore", "train.py", *line.split()]); print("<<", r.returncode, flush=True)

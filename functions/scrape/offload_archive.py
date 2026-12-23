"""Macの重いフォルダを、Windows(kenkyu-server)に圧縮ファイル1つとして送り、全ファイルのMD5を照合する。Mac側は消さない・一時ファイルも作らない。
Windowsに同じ名前で中身の違うファイルがあっても上書きしない(保管先は <プロジェクト>/_mac_archive/<パスの/を__に>.tar.gz)。
使い方(Mac。プロジェクトのルートで):
  python3 functions/scrape/offload_archive.py send <フォルダ...>      # 送信→Windowsで照合→OK なら logs/offload_archive.tsv に1行(フォルダ・件数・バイト・日時)
  python3 functions/scrape/offload_archive.py same <フォルダ...>      # 送信後にMac側が変わっていないかを、件数・サイズ・更新時刻で確認(消す直前に使う)
  戻す: ssh kenkyu-server "cmd /c type <保管先>" | tar -xzf - -C <プロジェクトのルート>
内部用(Windows側): recv <出力>(標準入力を保存) / check <保管ファイル> <一覧>
"""
import gzip, hashlib, io, os, subprocess, sys, tarfile, time
HOST = "kenkyu-server"; BASE = "C:/Users/meisn/mac-storage/house-race-deeplearning"; PY = "C:/Users/meisn/AppData/Local/Programs/Python/Python312/python.exe"
SKIP = lambda n: n == ".DS_Store" or n.startswith("._")


def files(d):
    for r, ds, fs in os.walk(d):
        ds.sort()
        for f in sorted(fs):
            if not SKIP(f): yield os.path.join(r, f)


def name(d): return d.strip("/").replace("/", "__")


def ssh(cmd, **k): return subprocess.Popen(["ssh", "-T", "-o", "BatchMode=yes", HOST, cmd], **k)


def put(path, data):
    p = ssh(f"{PY} {BASE}/_mac_archive/offload_archive.py recv {path}", stdin=subprocess.PIPE); p.communicate(data); assert p.returncode == 0, path


def send(d):
    t0 = time.time(); n = b = 0; man = []; out = f"{BASE}/_mac_archive/{name(d)}.tar.gz"
    p = ssh(f"{PY} {BASE}/_mac_archive/offload_archive.py recv {out}", stdin=subprocess.PIPE)
    with gzip.GzipFile(fileobj=p.stdin, mode="wb", compresslevel=4, mtime=0) as z, tarfile.open(fileobj=z, mode="w|") as t:
        for f in files(d):
            s = os.stat(f); x = open(f, "rb").read(); i = tarfile.TarInfo(f); i.size = len(x); i.mtime = s.st_mtime; t.addfile(i, io.BytesIO(x))   # 照合する値は、実際に送ったバイト列から作る
            man.append(f"{f}\t{len(x)}\t{hashlib.md5(x).hexdigest()}\t{s.st_mtime_ns}"); n += 1; b += len(x)
    p.stdin.close(); assert p.wait() == 0, "送信に失敗"
    m = gzip.compress("\n".join(man).encode()); put(out[:-7] + ".tsv.gz", m); os.makedirs("logs/offload", exist_ok=True); open(f"logs/offload/{name(d)}.tsv.gz", "wb").write(m)
    r = subprocess.run(["ssh", "-T", HOST, f"{PY} {BASE}/_mac_archive/offload_archive.py check {out} {out[:-7]}.tsv.gz"], capture_output=True, text=True, errors="replace"); ok = r.stdout.strip().startswith(f"OK {n} {b} ")
    print(("照合OK" if ok else "不一致!"), d, n, f"{b/1e9:.2f}GB", r.stdout.strip()[-200:], r.stderr[-300:], f"{time.time()-t0:.0f}s", flush=True)
    if ok: open("logs/offload_archive.tsv", "a").write(f"{d}\t{n}\t{b}\t{time.strftime('%F %T')}\n")


def same(d):
    a = {x.split("\t")[0]: x.split("\t") for x in gzip.open(f"logs/offload/{name(d)}.tsv.gz", "rt")}; bad = seen = 0
    for f in files(d):
        s = os.stat(f); seen += 1; q = a.get(f); bad += not (q and int(q[1]) == s.st_size and int(q[3]) == s.st_mtime_ns)
    print(d, "送信時から変化なし" if not bad and seen == len(a) else f"変化あり {bad}件 (今 {seen} / 送信時 {len(a)})")


def recv(out):
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out + ".part", "wb") as f:
        while x := sys.stdin.buffer.read(1 << 20): f.write(x)
    os.replace(out + ".part", out)


def check(arc, man):
    a = {}
    for x in gzip.open(man, "rt", encoding="utf-8"): q = x.rstrip("\n").split("\t"); a[q[0]] = (int(q[1]), q[2])
    n = b = bad = 0
    with tarfile.open(arc, "r|gz") as t:
        for i in t: x = t.extractfile(i).read(); n += 1; b += len(x); bad += a.pop(i.name, None) != (len(x), hashlib.md5(x).hexdigest())
    print("OK" if not bad and not a else f"NG {bad} {len(a)}", n, b, os.path.getsize(arc))


if __name__ == "__main__":
    c, v = sys.argv[1], sys.argv[2:]
    if c == "recv": recv(v[0])
    elif c == "check": check(*v)
    else: [{"send": send, "same": same}[c](d.rstrip("/")) for d in v]

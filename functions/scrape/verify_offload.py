"""MacのフォルダがWindowsに同じ内容で存在するかを、ファイルごとのMD5で照合する(読み取りのみ。削除はしない)。

使い方:
  Mac:     python3 verify_offload.py manifest <フォルダ名...> --out <dir>     → <dir>/<フォルダ名>.tsv.gz (相対パス, バイト, MD5)
  Windows: python verify_offload.py check <tsv.gz...>                          → 一致(ok)/改行コードだけ違う(eol)/サイズ・内容違い/欠け の件数と、一致しないファイルの例
フォルダは functions/scrape 直下のもの。一致以外が1件でもあれば、そのファイルは消してはいけない。
"""
import argparse, gzip, hashlib, os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

H = Path(__file__).resolve().parent
ap = argparse.ArgumentParser()
ap.add_argument("mode", choices=["manifest", "check"]); ap.add_argument("paths", nargs="+")
ap.add_argument("--out", default="."); ap.add_argument("--threads", type=int, default=4)
a = ap.parse_args()


def md5(p):
    with open(p, "rb") as f:
        return hashlib.file_digest(f, "md5").hexdigest() if hasattr(hashlib, "file_digest") else hashlib.md5(f.read()).hexdigest()


def one(p):
    return os.path.getsize(p), md5(p)


def chk(r):
    p = os.path.join(H, r[0])
    try:
        n = os.path.getsize(p)
    except OSError:
        return "missing"
    if n == int(r[1]):
        return "ok" if md5(p) == r[2] else "content"
    with open(p, "rb") as f:  # Windowsで保存すると改行がCRLFになる。LFに戻して同じなら中身は同じ
        return "eol" if hashlib.md5(f.read().replace(b"\r\n", b"\n")).hexdigest() == r[2] else "size"


with ThreadPoolExecutor(a.threads) as ex:
    for x in a.paths:
        if a.mode == "manifest":
            fs = [os.path.join(d, f) for d, _, g in os.walk(H / x) for f in g if f != ".DS_Store"]
            with gzip.open(Path(a.out) / f"{Path(x).name}.tsv.gz", "wt", encoding="utf-8") as o:
                for p, (n, h) in zip(fs, ex.map(one, fs, chunksize=1)):
                    o.write(f"{Path(p).relative_to(H).as_posix()}\t{n}\t{h}\n")
            print(x, len(fs), flush=True)
        else:
            rows = [l.rstrip("\n").split("\t") for l in gzip.open(x, "rt", encoding="utf-8")]
            res = list(ex.map(chk, rows))
            c = {k: res.count(k) for k in ("ok", "eol", "size", "content", "missing")}
            gb = sum(int(r[1]) for r, s in zip(rows, res) if s in ("ok", "eol")) / 1e9
            print(Path(x).name, c, f"一致 {gb:.2f}GB", [r[0] for r, s in zip(rows, res) if s not in ("ok", "eol")][:4], flush=True)

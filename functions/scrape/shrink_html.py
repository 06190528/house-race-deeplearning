"""取得して保存した HTML を後からまとめて小さくする(Windows 専用。取得側は変えない)。
  1) Yahoo だけ掃除: 全ページ共通のカテゴリメニュー(nav#js-categoryMenu)と、属性の無いサイト共通フッター、行頭の字下げを除く。
     除いたブロックは種類ごとに1部 _removed_blocks_yahoo.jsonl.gz に残す。表の注記の footer など他は触らない。
  2) scrape 配下の全 *.html を NTFS の透過圧縮(compact /exe:lzx)。読み方は変わらず、compact /u で戻せる。
使い方: python shrink_html.py            掃除(前回以降の分)→ 圧縮
        python shrink_html.py --dry 500  Yahoo の500件で試す(書き換えない)
        python shrink_html.py --compact-only <フォルダ名...>
停止: shrink_STOP を置く。ログ: ../../logs/shrink_html.out。最低の優先度で動く。
"""
import argparse, ctypes, gzip, hashlib, json, os, random, re, shutil, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
YAHOO = os.path.join(HERE, "yahooKeibaRawHtmlData")
STATE, STOP = os.path.join(HERE, "shrink_state.json"), os.path.join(HERE, "shrink_STOP")
KEEP = os.path.join(HERE, "_removed_blocks_yahoo.jsonl.gz")
NAV = re.compile(rb'<nav\b[^>]*\bid="js-categoryMenu"[^>]*>.*?</nav>', re.S)
FOOT = re.compile(rb"<footer>.*?</footer>", re.S)
INDENT = re.compile(rb"(\r?\n)[ \t]+")
PRE = re.compile(rb"(<(?:pre|textarea)\b.*?</(?:pre|textarea)>)", re.S | re.I)


def clean(x):
    """(掃除後, 除いたブロック)"""
    removed = []
    for pat, tag, must in ((NAV, b"<nav", b"/keiba/"), (FOOT, b"<footer", "スポーツナビ".encode())):
        m = pat.search(x)
        if m and m.group(0).count(tag) == 1 and must in m.group(0):
            removed.append(m.group(0)); x = x[:m.start()] + x[m.end():]
    y = b"".join(p if i % 2 else INDENT.sub(rb"\1", p) for i, p in enumerate(PRE.split(x)))
    if y.split() != x.split():   # 空白以外が変わったら元のまま
        raise ValueError("字下げ以外が変わる")
    return y, removed


def log(m):
    print(time.strftime("%m/%d %H:%M:%S"), m, flush=True)


def html_files(d, since, until):
    for root, _, names in os.walk(d):
        for n in names:
            if n.endswith(".html"):
                p = os.path.join(root, n); t = os.path.getmtime(p)
                if since <= t < until:
                    yield p


def one(p):
    try:
        st = os.stat(p); x = open(p, "rb").read(); y, removed = clean(x)
        if len(y) >= len(x):
            return 0, 0, []
        with open(p + ".shr", "wb") as w:
            w.write(y)
        os.utime(p + ".shr", (st.st_atime, st.st_mtime)); os.replace(p + ".shr", p)
        return len(x), len(y), removed
    except Exception as e:
        log(f"掃除せず {p}: {type(e).__name__} {e}"); return 0, 0, []


def clean_yahoo():
    since = json.load(open(STATE))["cleaned_until"] if os.path.exists(STATE) else 0
    until = time.time() - 3600   # 書いた直後の分は次回
    seen = set()
    if os.path.exists(KEEP):
        with gzip.open(KEEP, "rt", encoding="utf-8") as f:
            seen = {json.loads(l)["md5"] for l in f}
    n = a = b = 0; batch = []
    def flush(ex, keep):
        nonlocal n, a, b
        for x, y, removed in ex.map(one_keep, batch):
            n += 1; a += x; b += y
        batch.clear()
    keep_new = []
    def one_keep(p):
        # 元を書き換える前に、除くブロックを控える
        try:
            for blk in clean(open(p, "rb").read())[1]:
                h = hashlib.md5(b" ".join(blk.split())).hexdigest()
                if h not in seen:
                    seen.add(h); keep_new.append(json.dumps({"md5": h, "file": os.path.relpath(p, HERE), "html": blk.decode("utf-8", "replace")}, ensure_ascii=False))
        except Exception as e:
            log(f"掃除せず {p}: {type(e).__name__} {e}"); return 0, 0, []
        return one(p)
    with ThreadPoolExecutor(3) as ex:
        for p in html_files(YAHOO, since, until):
            batch.append(p)
            if len(batch) >= 3000:
                flush(ex, None)
                if keep_new:
                    with gzip.open(KEEP, "at", encoding="utf-8") as w:
                        w.write("".join(s + "\n" for s in keep_new))
                    keep_new.clear()
                log(f"掃除 {n}件 {a/1e9:.1f}GB→{b/1e9:.1f}GB 控え{len(seen)}種 空き{shutil.disk_usage(HERE).free/1e9:.1f}GB")
                if os.path.exists(STOP):
                    return False
        flush(ex, None)
    if keep_new:
        with gzip.open(KEEP, "at", encoding="utf-8") as w:
            w.write("".join(s + "\n" for s in keep_new))
    json.dump({"cleaned_until": until}, open(STATE, "w"))
    log(f"掃除 完了 {n}件 {a/1e9:.1f}GB→{b/1e9:.1f}GB 控え{len(seen)}種")
    return True


def compact(name):
    d = os.path.join(HERE, name); before = shutil.disk_usage(HERE).free
    log(f"圧縮 開始 {name} 空き{before/1e9:.1f}GB")
    r = subprocess.run(["compact", "/c", "/exe:lzx", "/i", "/q", f"/s:{d}", "*.html"], capture_output=True, creationflags=0x08000000 | 0x00000040)
    tail = r.stdout.decode("cp932", "replace").strip().splitlines()[-4:]
    log(f"圧縮 終了 {name} code{r.returncode} 空き{shutil.disk_usage(HERE).free/1e9:.1f}GB / " + " ".join(tail))


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--dry", type=int); ap.add_argument("--compact-only", nargs="*"); a = ap.parse_args()
    if a.dry:
        fs = []
        for root, _, names in os.walk(YAHOO):
            h = [n for n in names if n.endswith(".html")]; fs += [os.path.join(root, n) for n in random.sample(h, min(100, len(h)))]
        t0 = t1 = hit = err = 0; kinds = set()
        for p in random.sample(fs, min(a.dry, len(fs))):
            x = open(p, "rb").read()
            try:
                y, rm = clean(x)
            except ValueError:
                err += 1; continue
            t0 += len(x); t1 += len(y); hit += len(rm) == 2; kinds |= {hashlib.md5(b" ".join(b.split())).hexdigest() for b in rm}
            assert x.count(b"<table") == y.count(b"<table") and x.count(b"<tr") == y.count(b"<tr")
        print(f"試し {a.dry}件: {t0/1e6:.0f}MB→{t1/1e6:.0f}MB 2ブロックとも除けた{hit}件 失敗{err} 除いた種類{len(kinds)} 表と行の数は同じ"); return
    logs = os.path.join(HERE, "..", "..", "logs"); os.makedirs(logs, exist_ok=True)
    sys.stdout = sys.stderr = open(os.path.join(logs, "shrink_html.out"), "a", encoding="utf-8", buffering=1)
    ctypes.windll.kernel32.SetPriorityClass(ctypes.windll.kernel32.GetCurrentProcess(), 0x40)
    if a.compact_only:
        for n in a.compact_only:
            compact(n)
        return
    dirs = sorted(d for d in os.listdir(HERE) if os.path.isdir(os.path.join(HERE, d)) and d != "yahooKeibaRawHtmlData")
    ok = clean_yahoo()
    if ok:
        compact("yahooKeibaRawHtmlData")
        for d in dirs:
            if os.path.exists(STOP):
                break
            compact(d)
    log("終了")


if __name__ == "__main__":
    main()

"""JRA公式(accessO)の単勝・複勝オッズを、発走の約30/10/5/3/2/1分前に保存する(Stage1: 生HTML)。Windowsで常駐させる。
netkeibaのJRAオッズは発走64分前→約5分前にしか更新されず、動きが取れないため(20261223に確認)、JRAだけこちらを使う。NARは live_odds_loop.py のまま。

使い方(functions/scrape で。標準ライブラリだけで動く):
  python fetch_live_odds_jra.py --loop                 # 常駐(7〜18時だけ動く。止める: liveOddsJraRawHtml/STOP を置く)
  python fetch_live_odds_jra.py --list 20261220        # その日の開催一覧だけ表示(保存しない)
  python fetch_live_odds_jra.py --once 20261220 --races 202606050601,...   # 指定レースを今すぐ1回保存(slot=99。動作確認用)
保存: liveOddsJraRawHtml/<日付>/<race_id>_s<slot>.html(script/style除去・UTF-8)、_index.jsonl(取得時刻・発走時刻・ページの表示時刻)、_races.json(当日の一覧)
  表示時刻が読めなくてもHTMLは必ず保存する。解析は parse_live_odds_jra.py。
注意: cname の末尾は検査値なので、必ず一覧ページのリンクから取る(組み立てない)。2.5秒以上あける。403/429/503 は30分休む。
"""
import argparse, datetime as dt, json, os, re, sys, time, urllib.error, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__)); OUT = os.path.join(HERE, "liveOddsJraRawHtml")
URL = "https://www.jra.go.jp/JRADB/accessO.html"; TOP = "pw15oli00/6D"
JST = dt.timezone(dt.timedelta(hours=9)); SLOTS = [30, 10, 5, 3, 2, 1]
LEAD = 0.7      # N分前の枠は、N+0.7分前から取り始める(表示時刻が「N分以上前」に収まるように)
CUTOFF = 0.2    # 発走の0.2分前を過ぎたら取らない
_last = [0.0]


class Stop(Exception): pass


def now(): return dt.datetime.now(JST)


def get(cname):
    w = 2.5 - (time.time() - _last[0])
    if w > 0: time.sleep(w)
    req = urllib.request.Request(URL, data=("cname=" + cname).encode(), headers={"User-Agent": "Mozilla/5.0", "Content-Type": "application/x-www-form-urlencoded"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r: return r.read().decode("cp932", "replace")
    except urllib.error.HTTPError as e:
        if e.code in (403, 429, 503): raise Stop(f"HTTP {e.code}")
        raise
    finally: _last[0] = time.time()


def clean(t):
    for p in (r"<script\b.*?</script>", r"<style\b.*?</style>", r"<!--.*?-->"): t = re.sub(p, "", t, flags=re.S | re.I)
    return t


def to_race_id(cname):
    """pw151ou10 06 2026 05 06 01 20261220Z/.. (場 年 回 日 R 日付) → (race_id=年場回日R, 日付)。単勝・複勝以外は None。"""
    m = re.match(r"pw151ou10(\d{2})(\d{4})(\d{2})(\d{2})(\d{2})(\d{8})Z?/", cname)
    return (m[2] + m[1] + m[3] + m[4] + m[5], m[6]) if m else None


def day_races(date):
    """{race_id: {"cname":, "post": "HH:MM" か None(発走済など)}}。開催が無ければ空。"""
    out = {}
    for d in sorted(set(re.findall(r"'(pw15orl\d+/\w+)'", get(TOP)))):
        if d.split("/")[0][-8:] != date: continue
        page = get(d)
        for row in re.findall(r"<tr>.*?</tr>", page, flags=re.S):
            c = re.search(r"'(pw151ou[^']+)'", row)
            if not c: continue
            r = to_race_id(c[1])
            if not r or r[1] != date: continue
            t = re.search(r'<td class="time">\s*(\d{1,2})[時:](\d{2})', row)
            out[r[0]] = {"cname": c[1], "post": f"{int(t[1]):02d}:{t[2]}" if t else None}
    return out


def page_info(p):
    """ページの発走時刻と、オッズの時点の表示(例: 最終オッズ / ○時○分現在)。読めなければ None。"""
    a = re.search(r"発走時刻：\s*<strong>\s*(\d{1,2})時(\d{1,2})分", p); b = re.search(r'<div class="refresh_line">.*?<div class="cell time">(.*?)</div>', p, flags=re.S)
    return (f"{int(a[1]):02d}:{int(a[2]):02d}" if a else None), (re.sub(r"\s+", "", re.sub(r"<[^>]+>", "", b[1])) if b else None)


def save(date, rid, cname, slot):
    p = clean(get(cname)); at = now(); d = os.path.join(OUT, date); os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, f"{rid}_s{slot:02d}.html"), "w", encoding="utf-8") as f: f.write(p)   # 先に保存。解析の失敗で失わない
    post, shown = page_info(p)
    with open(os.path.join(d, "_index.jsonl"), "a", encoding="utf-8") as f:
        f.write(json.dumps({"race_id": rid, "slot": slot, "fetched_at": at.isoformat(timespec="seconds"), "post": post, "shown": shown, "bytes": len(p)}, ensure_ascii=False) + "\n")
    print(f"{at:%m-%d %H:%M:%S} {rid} s{slot:02d} 発走{post} 表示={shown}", flush=True); return post


def due_slot(mins):
    """発走まで mins 分の時に取るべき枠。無ければ None。枠は重ならない(次の枠が始まったら前の枠は諦める)。"""
    if mins < CUTOFF: return None
    ok = [s for s in SLOTS if mins <= s + LEAD]
    if not ok: return None
    s = min(ok); return s if s != 30 or mins > 20 else None


def loop():
    races, date, listed = {}, None, None
    while not os.path.exists(os.path.join(OUT, "STOP")):
        n = now()
        try:
            if not 7 <= n.hour < 18: time.sleep(60); continue
            today = f"{n:%Y%m%d}"
            if today != date: races, date, listed = {}, today, None
            if listed is None or (n - listed).total_seconds() > (900 if races else 3600):   # 発走時刻の変更に追随
                new = day_races(date); listed = now()
                for r, v in new.items(): races[r] = {"cname": v["cname"], "post": v["post"] or races.get(r, {}).get("post")}
                print(f"{listed:%m-%d %H:%M:%S} {date} 一覧 {len(new)}レース", flush=True)
                if races:
                    os.makedirs(os.path.join(OUT, date), exist_ok=True)
                    json.dump(races, open(os.path.join(OUT, date, "_races.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
            todo = []
            for r, v in races.items():
                if not v["post"]: continue
                h, m = map(int, v["post"].split(":")); mins = (n.replace(hour=h, minute=m, second=0, microsecond=0) - n).total_seconds() / 60
                s = due_slot(mins)
                if s and not os.path.exists(os.path.join(OUT, date, f"{r}_s{s:02d}.html")): todo.append((mins, r, s))
            if todo:
                _, r, s = min(todo); post = save(date, r, races[r]["cname"], s)
                if post: races[r]["post"] = post
                continue
        except Stop as e: print(f"{now():%m-%d %H:%M:%S} {e} のため30分休む", flush=True); time.sleep(1800)
        except Exception as e: print(f"{now():%m-%d %H:%M:%S} エラー {type(e).__name__}: {e}", flush=True); time.sleep(20)
        time.sleep(5)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--loop", action="store_true"); ap.add_argument("--list"); ap.add_argument("--once"); ap.add_argument("--races", default="")
    a = ap.parse_args(); os.makedirs(OUT, exist_ok=True)
    if a.loop: loop()
    elif a.list or a.once:
        rs = day_races(a.list or a.once); print(len(rs), "レース", list(rs.items())[:3])
        for r in filter(None, a.races.split(",")) if a.once else []: save(a.once, r, rs[r]["cname"], 99)
    else: ap.print_help()


if __name__ == "__main__":
    main()

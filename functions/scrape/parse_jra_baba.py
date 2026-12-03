"""
JRA クッション値・含水率PDFのパース(Stage2)。 入力: jraBabaPdf/<年>_<場><回>.pdf (fetch_jra_baba.pyで取得) 要 pdftotext
出力: data/jra_baba.csv  列: date(YYYYMMDD), venue(場名ローマ字), kai(開催回), nichiji(開催日次。測定のみの日は空),
  course(使用コース A〜D), cushion_time, cushion(芝), moist_time, turf_goal, turf_4c, dirt_goal, dirt_4c(含水率%)
使い方: python3 parse_jra_baba.py   (リーク注意: 測定は朝=発走前。前日・当日朝の値のみ使うこと)
"""
import csv, glob, os, re, subprocess
HERE = os.path.dirname(__file__)
VEN = {"sapporo":"01","hakodate":"02","fukushima":"03","niigata":"04","tokyo":"05","nakayama":"06","chukyo":"07","kyoto":"08","hanshin":"09","kokura":"10"}
num = r"(\d+\.\d+)"
row_re = re.compile(r"(?:第\s*(\d+)日\s+)?(\d+)月\s*(\d+)日\s+\S曜日\s+([A-Z]|\S{1,3}?)?\s*((?:\d{1,2}:\d{2}\s+)?(?:\d+\.\d+\s+)?(?:\d{1,2}:\d{2}\s+)?(?:\d+\.\d+\s*)*)$")
import datetime as dt
WD = "月火水木金土日"
def parse_blocks(txt, y, venue, kai):
    """2019-2024: 週次ブロック。見出しの開始日から曜日列(金土日など)の日付を連番で割り当てる"""
    out, cur, days = [], None, []
    num_ = r"\d+\.\d+"
    for line in txt.splitlines():
        h = re.search(r"(\d{4})年(\d+)月(\d+)日\s*(?:から|～|〜)", line)
        if h:
            cur = dt.date(int(h.group(1)), int(h.group(2)), int(h.group(3))); days = []; recs = {}; continue
        if cur is None: continue
        names = re.findall(r"([月火水木金土日])曜日", line)
        if names and not days and len(names) >= 2:   # 見出し(曜日の行)は、ブロックごとに最初の1回だけ使う
            days, d = [], cur
            for nm in names:   # 見出しの曜日に合う次の日付を割り当てる(列が飛ぶ週に対応)
                while WD[d.weekday()] != nm: d += dt.timedelta(days=1)
                days.append(d); d += dt.timedelta(days=1)
            recs = {d: dict(date=d.strftime("%Y%m%d"), venue=venue, kai=kai, nichiji="", course="", cushion_time="", cushion="", moist_time="", turf_goal="", turf_4c="", dirt_goal="", dirt_4c="", raw="") for d in days}
            out.extend(recs.values()); sec = None; continue
        if not days: continue
        v = re.findall(num_, line)
        if "クッション" in line and "芝" in line:
            for d, x in zip(days, v): recs[d]["cushion"] = x
        elif "芝コース含水率" in line: sec = "turf"
        elif "ダートコース含水率" in line: sec = "dirt"
        if ("ゴール前" in line or "コーナー" in line) and sec:
            key = f"{sec}_goal" if "ゴール前" in line else f"{sec}_4c"
            for d, x in zip(days, v): recs[d][key] = x
    return out
rows, bad = [], []
for f in sorted(glob.glob(os.path.join(HERE, "jraBabaPdf", "*.pdf"))):
    y, rest = os.path.basename(f)[:-4].split("_"); m = re.match(r"([a-z]+)(\d+)", rest)
    venue, kai = m.group(1), int(m.group(2))
    txt = subprocess.run(["pdftotext", "-layout", f, "-"], capture_output=True, text=True).stdout
    if int(y) <= 2024:
        rows.extend(parse_blocks(txt, y, venue, kai)); continue
    for line in txt.splitlines():
        mm = re.match(r"\s*(?:第\s*(\d+)日)?\s*(\d+)月\s*(\d+)日\s+\S曜日\s+(.*)$", line)
        if not mm: continue
        nichi, mo, d, rest_ = mm.groups()
        toks = rest_.split()
        course = ""
        if toks and re.fullmatch(r"[A-Z]|[A-Z]\S*", toks[0]) and not re.fullmatch(r"\d.*", toks[0]): course = toks.pop(0)
        # 残りは 時刻/数値の並び。 時刻(hh:mm)と数値を型で割り当てる
        t = [x for x in toks]
        times = [x for x in t if ":" in x]; vals = [x for x in t if re.fullmatch(r"\d+\.\d+", x)]
        # クッション測定があるか: 並びの先頭が時刻→値 のときのみ(ダート専用開催日は先頭がcushionなし)
        r = dict(date=f"{y}{int(mo):02d}{int(d):02d}", venue=venue, kai=kai, nichiji=nichi or "", course=course,
                 cushion_time="", cushion="", moist_time="", turf_goal="", turf_4c="", dirt_goal="", dirt_4c="", raw=" ".join(toks))
        seq = []
        for x in toks:
            seq.append(("T", x) if ":" in x else ("V", x) if re.fullmatch(r"\d+\.\d+", x) else ("O", x))
        # 典型形: T V T V V V V(クッション時刻,値,含水率時刻,4値)。クッション欠測: T V V V V(含水率のみ) 等
        kinds = "".join(k for k, _ in seq); v = [x for _, x in seq]
        if kinds == "TVTVVVV": r.update(cushion_time=v[0], cushion=v[1], moist_time=v[2], turf_goal=v[3], turf_4c=v[4], dirt_goal=v[5], dirt_4c=v[6])
        elif kinds == "TVVVV": r.update(moist_time=v[0], turf_goal=v[1], turf_4c=v[2], dirt_goal=v[3], dirt_4c=v[4])
        elif kinds == "TVTVV": r.update(cushion_time=v[0], cushion=v[1], moist_time=v[2], dirt_goal=v[3], dirt_4c=v[4])
        elif kinds == "TVTVVVV"[:0]: pass
        else: bad.append((f, line.strip(), kinds))
        rows.append(r)
out = os.path.join(HERE, "..", "..", "data", "jra_baba.csv")
with open(out, "w", newline="", encoding="utf-8") as fh:
    w = csv.DictWriter(fh, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)
print(f"行数={len(rows)} 想定外の並び={len(bad)} → {os.path.normpath(out)}")
for b in bad[:12]: print(b)

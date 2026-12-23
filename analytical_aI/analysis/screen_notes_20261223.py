"""短評・休み明けの記録・取消 × 市場との差の検定。事前登録は memos/prereg_notes_screen_20261223.md。
使い方(Mac。約2分): .venv/bin/python3 -m analytical_aI.analysis.screen_notes_20261223
入力: functions/scrape/raceData, data/race_dates.json, data/race_dates_new5.json(穴埋め分の日付),
      data/oikiri_eval.pkl, data/kb_kyuyou.jsonl.gz, data/kgj_scratch.jsonl.gz
作り方: race_dates_new5.json は Windows の prep_new5/meta.json の写し。kb_kyuyou は parse_keibabook_kyuyou.py、
      kgj_scratch は Windows の work_survey/extra_counts.py の出力(Windows の work_survey/)。
"""
import bisect, collections, gzip, json, os, re
from multiprocessing import Pool

import numpy as np
import pandas as pd

from analytical_aI.analysis import track_bias_pace_screen as T

HOLDOUT = "20251019"
RAW = os.path.join(T.ROOT, "functions", "scrape", "raceData")
DATA = os.path.join(T.ROOT, "data")
NANKAN_HYOGO = {"42", "43", "44", "45", "50", "51"}
GOOD = re.compile("上々|好仕上|万全|態勢整|絶好")
BAD = re.compile("ひと息|一息|追欲|追い欲|追い不足|重め|重目|太め|手前|途上|平凡|手控|急仕上")
MIXED = re.compile("良く|良好|上々")
DATES = {}


def init(d):
    DATES.update(d)


def one(rid):
    venue = rid[4:6]
    if venue == "65":
        return []
    d = rid[:4] + rid[6:10] if int(venue) >= 30 else DATES.get(rid)
    if not d or d >= HOLDOUT:
        return []
    hs = json.load(open(os.path.join(RAW, rid + ".json"))).get("horses", [])
    times = [h["time"] for h in hs if h.get("time")]
    if not times or min(times) > 160:
        return []
    return [(rid, d, venue, h.get("horse_id"), h.get("horse_name"), h.get("horse_number"), h.get("rank"), h["odds"])
            for h in hs if h.get("odds") and h.get("horse_id")]


def load():
    dates = json.load(open(os.path.join(DATA, "race_dates.json")))
    for k, v in json.load(open(os.path.join(DATA, "race_dates_new5.json"))).items():
        dates.setdefault(k, v["date"])
    ids = [f[:-5] for f in os.listdir(RAW) if f.endswith(".json")]
    with Pool(6, init, (dates,)) as p:
        rows = [r for part in p.map(one, ids, chunksize=500) for r in part]
    df = pd.DataFrame(rows, columns=["race_id", "date", "venue", "horse_id", "name", "horse_number", "rank", "odds"])
    assert df.date.max() < HOLDOUT
    inv = 1.0 / df.odds.astype(float)
    df["p_mkt"] = inv / inv.groupby(df.race_id).transform("sum")
    df["resid"] = (df["rank"] == 1).astype(int) - df.p_mkt
    df["band"] = pd.cut(df.p_mkt, [0, .03, .08, .2, 1.0], labels=["<3%", "3-8%", "8-20%", ">20%"])
    df["cl"] = df.date + "_" + df.venue
    df["league"] = np.where(df.venue.astype(int) <= 10, "JRA", "NAR")
    df = df.sort_values(["horse_id", "date", "race_id"]).reset_index(drop=True)
    df["prev_date"] = df.groupby("horse_id").date.shift()
    df["gap"] = (pd.to_datetime(df.date) - pd.to_datetime(df.prev_date)).dt.days
    df["prev_venue"] = df.groupby("horse_id").venue.shift()
    return df


def run(label, sub, expected, ctrl=()):
    """sub は列 x(0/1) を持つ。主の結果と、前半・後半、並べ替えの偽列を出す。"""
    T.CONTROLS["x"] = list(ctrl)
    r = T.regress(sub, "x")
    n1, n0 = int((sub.x == 1).sum()), int((sub.x == 0).sum())
    print(f"\n== {label}: x=1 {n1} / x=0 {n0} / {sub.date.min()}〜{sub.date.max()}")
    if r is None:
        print("   不成立(N<3000)"); return
    pt = lambda q: (q["beta_pt_per_sd"] / q["xsd"], q["se_pt"] / q["xsd"], q["z"])
    d, se, z = pt(r)
    mid = sub.date.sort_values().iloc[len(sub) // 2]
    halves = [T.regress(g, "x") for g in (sub[sub.date < mid], sub[sub.date >= mid])]
    hv = [None if h is None else round(pt(h)[0], 2) for h in halves]
    rng = np.random.default_rng(0)
    fake = []
    for _ in range(20):
        s = sub.copy()
        s["x"] = s.groupby("cl").x.transform(lambda v: rng.permutation(v.values))
        fake.append(T.regress(s, "x")["z"])
    print(f"   差 {d:+.2f}pt (SE {se:.2f}, z={z:+.2f}) 検出できる差 {2.8 * se:.2f}pt / 前半・後半 {hv} (境 {mid})")
    print(f"   偽列20回の z: 平均 {np.mean(fake):+.2f}, SD {np.std(fake):.2f}")
    for k, g in sub.groupby("x"):
        print(f"   x={k}: N={len(g)} 平均p_mkt={g.p_mkt.mean()*100:.2f}% 残差={g.resid.mean()*100:+.2f}pt")
    ok = np.sign(d) == expected and abs(z) >= 2.6 and all(h is not None and np.sign(h) == expected for h in hv)
    print("   判定:", "合格" if ok else "不合格")


def test_a(df):
    o = pd.read_pickle(os.path.join(DATA, "oikiri_eval.pkl"))
    o = o[~o.cancelled.astype(bool)].copy()
    o["horse_number"] = o.umaban.astype(int)
    j = df[df.league == "JRA"]
    m = j.merge(o[["race_id", "horse_number", "horse_id", "grade", "comment"]], on=["race_id", "horse_number"], suffixes=("", "_o"))
    print(f"\n[A] JRA行 {len(j)} のうち結合 {len(m)}、horse_id 一致 {(m.horse_id == m.horse_id_o).mean()*100:.2f}%")
    c = m[(m.horse_id == m.horse_id_o) & (m.grade == "C")].copy()
    up, flat = {"やや良化", "多少良化"}, {"変わらず", "前走並み", "平行線"}
    main = c[c.comment.isin(up | flat)].copy(); main["x"] = main.comment.isin(up).astype(int)
    run("A 主: C の上向き vs 横ばい", main, +1)
    sec = c.copy(); sec["x"] = sec.comment.isin(up).astype(int)
    run("A 副: C の上向き vs 他の全ての C", sec, +1)


def klass(note):
    p = re.split(r"[\s　]+", note)
    e = p[2] if len(p) > 2 else ""
    if BAD.search(e):
        return None if MIXED.search(e) else 0
    return 1 if GOOD.search(e) else None


def test_b(df):
    notes = {}
    for line in gzip.open(os.path.join(DATA, "kb_kyuyou.jsonl.gz"), "rt", encoding="utf-8"):
        _, name, _, _, ev = json.loads(line)
        for i, e in enumerate(ev):
            if e[0] == "R" and i and ev[i - 1][0] == "K":
                notes[(e[1][:10].replace("/", ""), name)] = ev[i - 1][1]
    d = df.copy()
    d["note"] = [notes.get((a, b)) for a, b in zip(d.date, d["name"])]
    d["prev_note"] = d.groupby("horse_id").note.shift()
    d = d[d.prev_note.notna() & (d.gap < 60)].copy()
    d["x"] = d.prev_note.map(klass)
    print(f"\n[B] 前走に記録があり60日未満の次走 {len(d)}、上下に分類できた {d.x.notna().sum()}")
    d = d[d.x.notna()].copy(); d["x"] = d.x.astype(int)
    run("B 主: 南関東・兵庫の 上 vs 下", d[d.venue.isin(NANKAN_HYOGO) & d.prev_venue.isin(NANKAN_HYOGO)], +1)
    run("B 副: JRA の 上 vs 下", d[d.league == "JRA"], +1)


def test_c(df):
    by_day = {(a, b): h for a, b, h in zip(df.date, df["name"], df.horse_id)}
    by_name = df.groupby("name").horse_id.unique()
    starts = {h: (list(g.date), list(g.index)) for h, g in df.groupby("horse_id", sort=False)}
    flag, seen = set(), collections.Counter()
    for line in gzip.open(os.path.join(DATA, "kgj_scratch.jsonl.gz"), "rt", encoding="utf-8"):
        day, _, td = json.loads(line)
        if day >= HOLDOUT or len(td) < 5 or td[4] not in ("疾病", "馬体故障"):
            continue
        seen["取消・除外"] += 1
        name = td[2]
        h = by_day.get((day, name))
        if h is None:
            u = by_name.get(name)
            h = u[0] if u is not None and len(u) == 1 else None
        if h is None:
            seen["馬を特定できない"] += 1; continue
        ds, idx = starts[h]
        i = bisect.bisect_right(ds, day)
        if i >= len(ds):
            seen["次走なし"] += 1; continue
        if (pd.Timestamp(ds[i]) - pd.Timestamp(day)).days <= 120:
            flag.add(idx[i]); seen["次走に結合"] += 1
    print(f"\n[C] {dict(seen)}")
    d = df[(df.league == "NAR") & df.gap.notna()].copy()
    d["x"] = d.index.isin(flag).astype(int)
    d["loggap"] = np.log1p(d.gap)
    run("C 主: 取消・除外の後の次走 vs その他", d, -1, ["loggap"])


if __name__ == "__main__":
    df = load()
    print(f"行 {len(df)} レース {df.race_id.nunique()} 日付 {df.date.min()}〜{df.date.max()}")
    for _, g in df.groupby("league"):
        print(" ", g.league.iloc[0], len(g), "勝ち馬/レース", round((g["rank"] == 1).sum() / g.race_id.nunique(), 3))
    test_a(df)
    test_b(df)
    test_c(df)

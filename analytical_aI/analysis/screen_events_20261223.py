"""JRAの被害馬・疾病の次走、Yahoo の順調度 × 市場との差。事前登録は memos/prereg_events_screen_20261223.md。
使い方(Mac。約2分): .venv/bin/python3 -m analytical_aI.analysis.screen_events_20261223
入力: screen_notes_20261223 と同じ raceData、data/kb_events.jsonl.gz, data/yahoo_junchou.jsonl.gz
"""
import collections, gzip, json, os

import numpy as np
import pandas as pd

from analytical_aI.analysis import screen_notes_20261223 as N
from analytical_aI.analysis import track_bias_pace_screen as T

VENUE = dict(zip("札幌 函館 福島 新潟 東京 中山 中京 京都 阪神 小倉".split(), ["%02d" % i for i in range(1, 11)]))


def run(label, sub, expected, ctrl=()):
    """x が 0/1 なら差、連続値なら x 1単位あたりの差。偽列は年×場で並べ替える。"""
    T.CONTROLS["x"] = list(ctrl)
    sub = sub.copy(); sub["x"] = sub.x.astype(float)
    r = T.regress(sub, "x")
    print(f"\n== {label}: 行 {len(sub)} / {sub.date.min()}〜{sub.date.max()} / x の分布 {dict(sub.x.value_counts().sort_index())}")
    if r is None:
        print("   不成立(N<3000)"); return
    pt = lambda q: q["beta_pt_per_sd"] / q["xsd"]
    mid = sub.date.sort_values().iloc[len(sub) // 2]
    halves = [T.regress(g, "x") for g in (sub[sub.date < mid], sub[sub.date >= mid])]
    hv = [None if h is None else round(float(pt(h)), 2) for h in halves]
    key = sub.date.str[:4] + "_" + sub.venue
    rng = np.random.default_rng(0); fake = []
    for _ in range(20):
        s = sub.copy(); s["x"] = s.groupby(key).x.transform(lambda v: rng.permutation(v.values))
        fake.append(T.regress(s, "x")["z"])
    print(f"   差 {pt(r):+.2f}pt (SE {r['se_pt'] / r['xsd']:.2f}, z={r['z']:+.2f}) 検出できる差 {r['MDE_pt'] / r['xsd']:.2f}pt / SDあたりの検出できる差 {r['MDE_pt']:.2f}pt / 前半・後半 {hv}")
    print(f"   偽列20回の z: 平均 {np.mean(fake):+.2f}, SD {np.std(fake):.2f}")
    ok = np.sign(pt(r)) == expected and abs(r["z"]) >= 2.6 and all(h is not None and np.sign(h) == expected for h in hv)
    print("   判定:", "合格" if ok else "不合格")


def events(df):
    """(race_id, 馬番) の集合を、被害馬と疾病で返す。"""
    jra = df[df.league == "JRA"]
    rid = {(r.date, r.venue, int(r.race_id[-2:])): r.race_id for r in jra.drop_duplicates("race_id").itertuples()}
    num = {(r.race_id, r.name): r.horse_number for r in jra.itertuples()}
    victim, sick, c = set(), set(), collections.Counter()
    for line in gzip.open(os.path.join(N.DATA, "kb_events.jsonl.gz"), "rt", encoding="utf-8"):
        day, venue, rno, vs, ss = json.loads(line)
        if day >= N.HOLDOUT or venue not in VENUE or not (vs or ss):
            continue
        r = rid.get((day, VENUE[venue], rno))
        c["victim"] += len(vs); c["sick"] += len(ss)
        if r is None:
            c["race_miss_victim"] += len(vs); c["race_miss_sick"] += len(ss); continue
        victim |= {(r, h) for h in vs}
        for name, _ in ss:
            if (r, name) in num:
                sick.add((r, num[(r, name)]))
            else:
                c["sick_name_miss"] += 1   # 競走中止などで確定オッズの行が無い馬を含む
    print("[D/E] 抜き出し", dict(c))
    return victim, sick


if __name__ == "__main__":
    df = N.load()
    victim, sick = events(df)
    g = df.groupby("horse_id")
    df["prev_race"] = g.race_id.shift(); df["prev_num"] = g.horse_number.shift()
    keys = list(zip(df.prev_race, df.prev_num))
    base = df.league.eq("JRA") & df.gap.notna()
    for label, s, days, sign in (("D 被害馬の次走", victim, 180, +1), ("E 疾病の次走", sick, 365, -1)):
        d = df[base].copy()
        d["x"] = [int(k in s and gap <= days) for k, gap in zip([keys[i] for i in d.index], d.gap)]
        d["loggap"] = np.log1p(d.gap)
        run(label, d, sign, ["loggap"])

    # F: Yahoo 順調度
    rows = []
    for line in gzip.open(os.path.join(N.DATA, "yahoo_junchou.jsonl.gz"), "rt", encoding="utf-8"):
        r, hs = json.loads(line)
        rows += [(r, name, mark, stars) for mark, name, stars in hs if name]
    y = pd.DataFrame(rows, columns=["race_id", "name", "mark", "stars"]).drop_duplicates(["race_id", "name"])
    m = df[df.league == "JRA"].merge(y, on=["race_id", "name"])
    print(f"\n[F] 予想の行(2025-10-19より前に限らない) {len(y)}、結合 {len(m)}、レース {m.race_id.nunique()}")
    m["x"] = m.stars
    m["m_tai"] = (m["mark"] == "対抗").astype(float); m["m_ana"] = (m["mark"] == "単穴").astype(float)
    run("F 順調度(星1つあたり)", m, +1, ["m_tai", "m_ana"])

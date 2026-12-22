"""
keibaodds NAR 生JSON(keibaoddsRawJsonData_nar/) → data/keibaodds_timeseries_nar.json
JRA版 parse_keibaodds_timeseries.parse_race を再利用(形式は同じ)。NARは「最終オッズ」ラベルが先頭('最終')の場合がある点に注意(下で正規化)。
使い方:
  全部を作り直す: .venv/bin/python3 functions/scrape/parse_keibaodds_timeseries_nar.py
  別ファイルに出す: ... --out <出力.json>(1レースずつ書くのでメモリを使わない。Windows用)
  追記する:        ... --append <別ファイル.json>(既存のキーは変えない。重複があれば何もせず止まる。元は <data>.before に残す)
"""
import argparse, glob, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import parse_keibaodds_timeseries as P

MAIN = os.path.join(HERE, "..", "..", "data", "keibaodds_timeseries_nar.json")


def build(out_path):
    seen, why_c = set(), {}
    with open(out_path + ".tmp", "w", encoding="utf-8") as f:
        f.write("{")
        for p in sorted(glob.glob(os.path.join(HERE, "keibaoddsRawJsonData_nar", "*.json"))):
            d = json.load(open(p, encoding="utf-8")); date = os.path.basename(p)[:-5]
            for race in (d.get("nar_info") or {}).get("race_info") or []:
                # NARの確定ラベルは「最終」。JRA版は「最終オッズ」を前提にしているので置換
                for k, v in ((race.get("odds_info") or {}).get("time_odds_times") or {}).items():
                    race["odds_info"]["time_odds_times"][k] = [P.FINAL_LABEL if x == "最終" else x for x in v]
                res, why = P.parse_race(race, date)
                if res is None: why_c[why] = why_c.get(why, 0) + 1; continue
                rid, rec = res
                if rid in seen: why_c["重複"] = why_c.get("重複", 0) + 1; continue
                f.write(("," if seen else "") + json.dumps(rid) + ":" + json.dumps(rec, ensure_ascii=False, separators=(",", ":"))); seen.add(rid)
        f.write("}")
    os.replace(out_path + ".tmp", out_path)
    print(len(seen), "races; skipped:", why_c)


def append(add_path):
    cur = json.load(open(MAIN, encoding="utf-8")); add = json.load(open(add_path, encoding="utf-8"))
    dup = set(cur) & set(add)
    if dup: sys.exit(f"既存と重複 {len(dup)}件 {sorted(dup)[:3]}。何も変更していない")
    n = len(cur); cur.update(add)
    with open(MAIN + ".tmp", "w", encoding="utf-8") as f:
        json.dump(cur, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(MAIN, MAIN + ".before"); os.replace(MAIN + ".tmp", MAIN)
    print(f"追記 {n} + {len(add)} = {len(cur)}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=MAIN); ap.add_argument("--append")
    a = ap.parse_args()
    append(a.append) if a.append else build(a.out)

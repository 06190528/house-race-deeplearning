"""競走中止の馬を残した前処理(次の版のモデル用)。固定済みモデル(nar_v*・jra_v1)の入力には使わない。
使い方: python -m analytical_aI.data.keep_dnf          → data/cache/preprocessed_dnf.pkl を作る(従来の preprocessed.pkl は読み書きしない)
仕組み: preprocessor.py は変えず、渡す生データの着順と、欠けているJRAの距離・芝ダ(data/race_course_jra.json。memos/prereg_nar_fill.md)を直す。
  ・「中」(競走中止)・「失」(失格)でオッズがある馬 → 着順=そのレースの出走頭数(最下位。複数なら同着。3頭以下でも4着以下にする)、dnf=True。過去走としても最下位に数える
  ・「2(降)」のような降着 → 先頭の数字
  ・取消・除外・空欄など → 従来どおり落ちる
  注意: dnf列は結果そのもの。特徴量にしない(集計・検査にだけ使う)。追加の束(extra_*)も中止馬を含めて作り直さないと、中止馬の行だけ欠損になり結果が漏れる。
"""
import collections, json, pickle, re, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data/cache/preprocessed_dnf.pkl"
LOSE = ("中", "失")


def _rank(h):
    m = re.match(r"(\d+)", str(h.get("rank") or ""))
    return int(m.group(1)) if m else None


def keep_dnf(raw):
    """生レコードのリスト(load_and_process_race_dataの戻り値)をその場で直して返す。件数の内訳も返す。"""
    n = collections.Counter(h["race_id"] for h in raw if _rank(h) is not None or h.get("rank") in LOSE and h.get("odds"))
    count = collections.Counter()
    for h in raw:
        r, v = str(h.get("rank")), _rank(h)
        h["dnf"] = r in LOSE and bool(h.get("odds"))
        if h["dnf"]:
            h["rank"] = max(n[h["race_id"]], 4); count[r] += 1
            h["corner_passing"] = h.get("corner_passing") or []  # 束Fはリストを前提にする
        elif v is not None:
            if not r.isdigit():
                h["rank"] = v; count["降着など"] += 1
        else:
            count["落とす:" + r] += 1
    return raw, count


def main():
    from analytical_aI.data.loader import load_and_process_race_data
    from analytical_aI.data.preprocessor import preprocess_data
    from analytical_aI.analysis.build_jra_t0 import fill
    t = time.time()
    raw, count = keep_dnf(load_and_process_race_data(str(ROOT / "functions/scrape/raceData")))
    print("置き換え・除外の内訳", dict(count), flush=True)
    print("距離・芝ダの補完(レース, できない)", fill(raw, json.load(open(ROOT / "data/race_course_jra.json", encoding="utf-8"))), flush=True)
    df, _ = preprocess_data(raw)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT, "wb") as f:
        pickle.dump({"df": df}, f, protocol=5)
    print("保存", OUT, df.shape, f"{time.time() - t:.0f}s")


if __name__ == "__main__":
    main()

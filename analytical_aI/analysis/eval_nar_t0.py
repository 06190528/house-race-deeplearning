"""NAR T-0(最後のclockの単勝オッズ土台)の評価を、小さな表1つで行う。統合(20261223)後の採否判定はこれを使う(eval_nar_extra と同じ計算・同じ判定)。

使い方:
  1) 表を作る(Mac。前処理キャッシュ・時系列オッズ・extra_O を変えたら作り直す): .venv/bin/python3 -m analytical_aI.analysis.eval_nar_t0 build
  2) 比べる(Windowsでも可。必要なのは表と extra_<名>.pkl だけ):
     python -m analytical_aI.analysis.eval_nar_t0 compare --base P+R+B1+O --cand P+R+B1+O+PW:pw_gap,pw_d10 [--seed-base 100] [--workers 5] [--hp <JSON>] [--cand-hp <JSON>]
  組: P=FEATURE_COLSから束R・DROPを除いたもの / R=レーティング7列 / B1=10列 / O=発走前オッズの動き6列 / <名>:<列,列>=data/cache/extra_<名>.pkl の列(モデル内の名前は <名>__<列>)
  同じ基準を使う compare は同時に走らせない(同じファイルを二重に作るため)
出力: runs/nar_t0/<表のID>/s<seed>x<本数>/<特徴量の組のハッシュ>_w<i>.pkl(同じ組・seedの予測は再利用)と、compare_<..>.json。
判定: 選定用4窓(eval_nar_screen.WINS)のプール差>=+0.0005 かつ99%CI下限>0 かつ4窓中3窓以上で正。最終確認用(2025-10-19〜)は、この版では評価しない。
"""
import argparse, hashlib, json, os, sys, time
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_extra import B1
from analytical_aI.analysis.eval_nar_screen import WINS, check_window, winner_logp

TABLE = os.path.join(root, "data/cache/nar_t0.pkl"); META = os.path.join(root, "data/cache/nar_t0.json")
R = ["rt", "rt_rel", "rt_n", "rt_chg", "opp_ahead5", "opp_behind5", "opp_all5"]
O = ["o_d30", "o_d30_rel", "o_d10", "o_d10_rel", "o_d5", "o_d5_rel"]
KEY = ["race_id", "horse_number"]


def join(d, x, cols, pre="", max_lack=0.0):
    """列を pre+列名 で足す(表の列と名前がぶつからない)。キーの欠けは古いファイルの印なので止める(値のNaNは許す)。"""
    x = x[KEY + cols].copy(); x["race_id"] = x["race_id"].astype(str); x["horse_number"] = x["horse_number"].astype(int)
    m = d[KEY].merge(x, on=KEY, how="left", validate="1:1", indicator=True); assert len(m) == len(d)
    lack = int((m["_merge"] != "both").sum()); assert lack <= max_lack * len(d), f"表にあるのにextraに無い行 {lack}/{len(d)}(古いextraの疑い)"
    for c in cols: d[pre + c] = m[c].values
    return d


def build():
    import pickle
    from analytical_aI.data.preprocessor import FEATURE_COLS
    df = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"]
    p = [f for f in FEATURE_COLS if f not in P.DROP and f not in R]
    miss = [c for c in p + R + B1 if c not in df.columns]; assert not miss, miss
    df = df[list(dict.fromkeys(KEY + ["horse_id", "date", "label", "odds"] + p + R + B1))]
    df = df[df["race_id"].astype(str).str[4:6].astype(int) > 10].copy(); df["race_id"] = df["race_id"].astype(str); df["horse_number"] = df["horse_number"].astype(int)
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    d = P.build(df, 0, False, True); d = join(d, pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl")), O)
    d.to_pickle(TABLE + ".tmp"); os.replace(TABLE + ".tmp", TABLE)
    h = hashlib.md5(open(TABLE, "rb").read()).hexdigest()[:8]
    json.dump({"id": h, "P": p, "rows": len(d), "races": int(d.race_id.nunique()), "built": time.strftime("%F %T")}, open(META, "w"), ensure_ascii=False)
    print(h, d.shape, d.race_id.nunique(), "races", d.date.min(), d.date.max()); print("被覆", d[p + R + B1 + O].notna().mean().round(3).to_dict())
    for s, e in WINS: print(s, e, d[(d.date >= s) & (d.date < e)].race_id.nunique(), "学習", d[d.date < s].race_id.nunique())


def feats_of(spec, meta, d):
    out = []
    for g in spec.split("+"):
        if ":" in g:
            nm, cs = g.split(":"); cs = cs.split(","); new = [c for c in cs if f"{nm}__{c}" not in d.columns]
            if new: join(d, pd.read_pickle(os.path.join(root, f"data/cache/extra_{nm}.pkl")), new, f"{nm}__")
            out += [f"{nm}__{c}" for c in cs]
        else: out += {"P": meta["P"], "R": R, "B1": B1, "O": O}[g]
    assert len(out) == len(set(out)), "列が重複"
    return out


def predict(d, feats, meta, a, hp=""):
    """窓ごとの予測。特徴量の組(名前と中身)が同じなら保存済みを使う。"""
    hp = json.dumps(json.loads(hp), sort_keys=True) if hp else ""   # HPを変えた時だけキーに入れる(空なら従来と同じキー)
    h = hashlib.md5(hp.encode() + ",".join(feats).encode() + pd.util.hash_pandas_object(d[feats], index=False).values.tobytes()).hexdigest()[:10]
    out = os.path.join(root, "runs/nar_t0", meta["id"], f"s{a.seed_base}x{a.seeds}"); os.makedirs(out, exist_ok=True)
    json.dump(feats, open(os.path.join(out, f"{h}_feats.json"), "w")); res = []
    for i, (s0, e0) in enumerate(WINS):
        f = os.path.join(out, f"{h}_w{i}.pkl")
        if not os.path.exists(f):
            t = time.time(); tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            os.environ["EVAL_HP_JSON"] = hp or "{}"
            P.fit_predict(tr, te, feats, [a.seed_base + j for j in range(a.seeds)], a.workers, "odds_pre").to_pickle(f + ".tmp"); os.replace(f + ".tmp", f)
            print(f"  {h} 窓{i} {time.time()-t:.0f}s (train {len(tr)}, test {len(te)})", flush=True)
        r = pd.read_pickle(f); check_window(r, s0, e0, f); res.append(r)
    return h, res


def vs_market(rs):
    """市場(T-0の単勝オッズ)との勝ち馬log pの差。窓別の平均と、4窓プールの99%CI。"""
    z = [(winner_logp(r) - np.log(r[r.win].drop_duplicates("race_id").set_index("race_id").pk_used)).dropna().values for r in rs]
    x = np.concatenate(z); bs = E._boot_means(x, np.random.default_rng(11))
    return [round(float(v.mean()), 5) for v in z], f"プール {x.mean():+.5f} 99%CI[{np.quantile(bs, .005):+.5f},{np.quantile(bs, .995):+.5f}]"


def compare(a):
    meta = json.load(open(META)); d = pd.read_pickle(TABLE); assert len(d) == meta["rows"]
    fb, fc = feats_of(a.base, meta, d), feats_of(a.cand, meta, d)
    add = [c for c in fc if c not in fb]; print("追加", add, "外す", [c for c in fb if c not in fc]); print("被覆", d[add].notna().mean().round(3).to_dict(), flush=True)
    hb, b = predict(d, fb, meta, a, a.hp); hc, c = predict(d, fc, meta, a, a.cand_hp or a.hp); rng = np.random.default_rng(7)
    for nm, rs in (("基準", b), ("候補", c)):
        print(nm, "市場(T-0)との差", *vs_market(rs))
    diffs = []
    for rb, rc in zip(b, c):
        x, y = winner_logp(rb), winner_logp(rc); assert x.index.equals(y.index); diffs.append((y - x).values)
    per = [float(x.mean()) for x in diffs]; z = np.concatenate(diffs); bs = E._boot_means(z, rng)
    m, lo, hi = float(z.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995)); ok = m >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
    print(f"{a.base} → {a.cand} {a.hp} {a.cand_hp} seed{a.seed_base}\n  プール差 {m:+.5f} SE {z.std()/len(z)**.5:.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p, 5) for p in per]} n={len(z)} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
    json.dump({**vars(a), "table": meta["id"], "mean": m, "lo": lo, "hi": hi, "per_window": per, "n": len(z), "accept": bool(ok)},
              open(os.path.join(root, "runs/nar_t0", meta["id"], f"s{a.seed_base}x{a.seeds}", f"compare_{hb}_{hc}.json"), "w"), ensure_ascii=False)


def main():
    ap = argparse.ArgumentParser(); s = ap.add_subparsers(dest="cmd", required=True); s.add_parser("build"); q = s.add_parser("compare")
    q.add_argument("--base", required=True); q.add_argument("--cand", required=True); q.add_argument("--seeds", type=int, default=5)
    q.add_argument("--seed-base", type=int, default=100); q.add_argument("--workers", type=int, default=5)
    q.add_argument("--hp", default="", help="基準と候補の両方に使うHP")
    q.add_argument("--cand-hp", default="", help='候補側だけのHP 例: {"num_leaves":15}'); a = ap.parse_args()
    build() if a.cmd == "build" else compare(a)


if __name__ == "__main__":
    main()

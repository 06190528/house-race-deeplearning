#!/usr/bin/env python3
"""無人の自動改善ループのrunner。モデル(claude -p)は「1起動=1実験の実装」だけ。評価・採否・git・待機は全部このスクリプト(トークン0)。

使い方(プロジェクトルート=メインのリポジトリで。runnerのコードは常にここから動かす):
  caffeinate -i nohup .venv/bin/python3 loop/runner.py --deadline 2026-11-26T16:00+09:00 > logs/nohup_loop_YYYYMMDD.out 2>&1 &
  .venv/bin/python3 loop/runner.py --dry-run          # モデルを1回だけ呼び、固定費(usage/total_cost_usd)を実測。評価はしない
  .venv/bin/python3 loop/runner.py --setup-only       # worktree・バックアップ・基準の作成だけ
止める: `touch loop_state/STOP`(次の区切りで正常終了)。
状態: loop_state/ (history.tsv=全実験の結果, runs/<name>/=評価結果, logs/=モデル起動のログ, STOP, lock)
作業場所: 専用worktree(WORKTREE)のブランチ loop/20261201(bde03db=resid構造から分岐。評価は --objective resid・5seeds)。メインの作業ツリー・data・racedataは触らない。

ループ:
  (a) 機械的な実験(FEATURE_COLSに既存の候補列を足す/外す)と、(b)モデルが考える新特徴量 を交互に回す。
  採否は eval_v2.py の固定ルール。ACCEPT→worktreeでコミットして基準を更新 / REJECT→対象2ファイルだけgit checkoutで戻す。
停止条件: 期限(--deadline) / STOP / 連続棄却N回 / 失敗が連続M回 / 同じdevへの試行回数の上限 / アイデア切れ。
期限(16:00)を過ぎたら、新しいモデル起動はしない。WORKLOGに「リセットで停止」と書いて終了する。
"""
import argparse
import datetime as dt
import fcntl
import json
import os
import random
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
WT = Path("/Users/kitano/pj/house-race-loop")
BRANCH = "loop/20261201"
STATE = REPO / "loop_state"
RUNS = STATE / "runs"
HIST = STATE / "history.tsv"
PY = str(REPO / ".venv/bin/python3")
ALLOWED_FILES = {"analytical_aI/data/feature_engineering.py", "analytical_aI/data/preprocessor.py"}
SEED_BASE = 100
MAX_TRIALS = 100         # 20261203変更: 40→100。基準固定+確認段階を分けるため。旧履歴の試行(約39件)をPRIOR_TRIALSとして通算で数える
PRIOR_TRIALS = 39
ACCEPT_DIR = STATE / "accepted"
EVAL_TIMEOUT = 60 * 40
MODEL_TIMEOUT = 60 * 20
SUSPECT_LL_GAIN = 0.01   # 1実験でこれ以上LLが改善したらリークとして棄却(通常は1e-3以下。0.005超は切り詰め検定を必須にする)
GATE_LL_GAIN = 0.003


def now():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=9)))


def log(msg):
    print(f"[{now():%H:%M:%S}] {msg}", flush=True)


def sh(cmd, cwd=WT, timeout=None, check=False, env=None):
    r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout, env=env)
    if check and r.returncode != 0:
        raise RuntimeError(f"{cmd} -> {r.returncode}\n{r.stderr[-1500:]}")
    return r


# ------------------------------------------------------------------ セットアップ
def data_fingerprint():
    """データ保護: racedata/data の件数・合計サイズ・最大mtime。ループの前後で変わったら停止する。"""
    out = {}
    for rel in ["functions/scrape/racedata", "data"]:
        n = size = 0
        mt = 0.0
        for root, dirs, files in os.walk(REPO / rel):
            if "cache" in dirs and rel == "data":
                dirs.remove("cache")   # キャッシュはloaderが更新するので対象外
            if rel == "data" and root == str(REPO / "data"):
                dirs[:] = [d for d in dirs if d not in ("cache", "external")]
                files = [f for f in files if not f.startswith("keibaodds")]
            for f in files:
                st = os.stat(os.path.join(root, f))
                n += 1
                size += st.st_size
                mt = max(mt, st.st_mtime)
        out[rel] = [n, size, mt]
    return out


def setup():
    STATE.mkdir(exist_ok=True)
    RUNS.mkdir(exist_ok=True)
    (STATE / "logs").mkdir(exist_ok=True)
    # 1) データのAPFSクローンバックアップ(コピー・オン・ライト。容量はほぼ増えない)
    bk = Path.home() / "backup_house_race_20261126"
    if not bk.exists():
        bk.mkdir()
        sh(["cp", "-cR", str(REPO / "functions/scrape/racedata"), str(bk / "racedata")], cwd=REPO, check=True)
        sh(["cp", "-cR", str(REPO / "data"), str(bk / "data")], cwd=REPO, check=True)
        log(f"バックアップ作成: {bk}")
    # 2) 専用worktree
    if not WT.exists():
        sh(["git", "worktree", "add", str(WT), "-b", BRANCH, "HEAD"], cwd=REPO, check=True)
        log(f"worktree作成: {WT} ({BRANCH})")
    # 2.5) 評価コードは常にメインと同じにする(worktreeのコミットとして同期。モデルは編集できない)
    for rel in ["analytical_aI/analysis/eval_v2.py", "analytical_aI/analysis/check_leak_truncation.py",
                "analytical_aI/data/chrono.py", "analytical_aI/data/loader.py"]:
        dst = WT / rel
        if not dst.exists() or dst.read_bytes() != (REPO / rel).read_bytes():
            shutil.copy2(REPO / rel, dst)
            sh(["git", "add", rel], check=True)
    if sh(["git", "diff", "--cached", "--quiet"]).returncode != 0:
        sh(["git", "commit", "-q", "-m", "loop: 評価コードをメインと同期"], check=True)
    # 3) 追跡されていないデータ・資産を、worktreeにシンボリックリンクで見せる(dataはキャッシュだけ別物にする)
    for rel in ["functions/scrape/racedata", "functions/scrape/pedigree.json", "functions/scrape/keibalab"]:
        src, dst = REPO / rel, WT / rel
        if src.exists() and not dst.exists():
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.symlink_to(src)
    (WT / "data").mkdir(exist_ok=True)
    for f in (REPO / "data").iterdir():
        if f.name == "cache":
            continue
        d = WT / "data" / f.name
        if not d.exists():
            d.symlink_to(f)
    (WT / "data/cache").mkdir(exist_ok=True)
    if not (WT / "data/cache/preprocessed.pkl").exists() and (REPO / "data/cache/preprocessed.pkl").exists():
        shutil.copy2(REPO / "data/cache/preprocessed.pkl", WT / "data/cache/preprocessed.pkl")
    (WT / "memos/loop").mkdir(parents=True, exist_ok=True)
    if not (WT / ".venv").exists():
        (WT / ".venv").symlink_to(REPO / ".venv")
    # worktreeのloop/・eval_v2はメインと同じにしておく(コミット済みのものがworktreeに入る前提。差分があれば同期)
    for rel in ["loop/PROTOCOL.md", "loop/IDEAS.md"]:
        shutil.copy2(REPO / rel, WT / "memos/loop" / Path(rel).name)
    if not HIST.exists():
        HIST.write_text("time\tname\tkind\tdecision\tsummary\n")


def append_hist(name, kind, decision, summary):
    with open(HIST, "a") as f:
        f.write(f"{now():%Y-%m-%d %H:%M}\t{name}\t{kind}\t{decision}\t{summary.replace(chr(9), ' ').replace(chr(10), ' ')}\n")
    shutil.copy2(HIST, WT / "memos/loop/HISTORY.tsv")


def tried_names():
    names = set()
    if HIST.exists():
        for line in HIST.read_text().splitlines()[1:]:
            p = line.split("\t")
            if len(p) > 1:
                names.add(p[1])
    return names


# ------------------------------------------------------------------ FEATURE_COLS の編集(機械的な実験のacceptで使う)
def _feature_block(text):
    m = re.search(r"FEATURE_COLS = \[(.*?)\n\]", text, re.S)
    return m


def get_feature_cols():
    ns = {}
    src = (WT / "analytical_aI/data/preprocessor.py").read_text()
    m = _feature_block(src)
    return re.findall(r'^\s*"([A-Za-z0-9_]+)"', m.group(1), re.M)


def all_candidate_cols():
    src = (WT / "analytical_aI/data/preprocessor.py").read_text()
    m = re.search(r"ALL_CANDIDATE_COLS = \[(.*?)\n\]", src, re.S)
    return re.findall(r'"([A-Za-z0-9_]+)"', re.sub(r"#.*", "", m.group(1)))


def edit_feature_cols(add=None, drop=None):
    p = WT / "analytical_aI/data/preprocessor.py"
    src = p.read_text()
    m = _feature_block(src)
    body = m.group(1)
    if drop:
        body = "\n".join(l for l in body.split("\n") if not re.match(rf'^\s*"{drop}",', l))
    if add:
        body += f'\n    "{add}",                       # loop: 機械的な追加実験で採用'
    p.write_text(src[:m.start(1)] + body + src[m.end(1):])


def mech_queue():
    feats = get_feature_cols()
    cands = [c for c in all_candidate_cols() if c not in feats]
    items = [("add", c) for c in cands] + [("drop", c) for c in feats]
    random.Random(20261126).shuffle(items)
    done = tried_names()
    return [(k, c) for k, c in items if f"{k}:{c}" not in done]


# ------------------------------------------------------------------ 評価
def run_eval(name, extra=()):
    out = RUNS / name
    cmd = [PY, "-m", "analytical_aI.analysis.eval_v2", "run", "--out", str(out), "--seed-base", str(SEED_BASE), "--objective", "resid", "--seeds", "5", *extra]
    r = sh(cmd, timeout=EVAL_TIMEOUT)
    (STATE / "logs" / f"eval_{name.replace(':', '_')}.log").write_text((r.stdout or "")[-4000:] + "\n" + (r.stderr or "")[-4000:])
    if r.returncode != 0 or not (out / "races.pkl").exists():
        raise RuntimeError("eval失敗: " + (r.stderr or "")[-600:])
    return out


def compare(base, cand):
    j = STATE / "logs" / "last_compare.json"
    r = sh([PY, "-m", "analytical_aI.analysis.eval_v2", "compare", "--base", str(base), "--cand", str(cand), "--json", str(j)])
    if r.returncode != 0:
        raise RuntimeError("compare失敗: " + (r.stdout + r.stderr)[-600:])
    return json.loads(j.read_text())


LEAK_BASE = STATE / "leak_baseline.json"


def leak_mismatch_cols():
    """切り詰め検定を回し、不一致のあった列名の集合を返す(終了コードは基準でも1になりうるので使わない)。"""
    r = sh([PY, "-m", "analytical_aI.analysis.check_leak_truncation", "--dates", "auto"], timeout=60 * 30)
    cols = set(re.findall(r"不一致 ([A-Za-z0-9_]+):", r.stdout))
    cols |= {m[0] for m in re.findall(r"で([A-Za-z0-9_]+)が不一致: (\d+)/", r.stdout) if int(m[1]) > 0}
    if "結果:" not in r.stdout:
        raise RuntimeError("切り詰め検定が完走しなかった: " + (r.stdout + r.stderr)[-400:])
    return cols


def leak_gate():
    """基準で既に不一致の列(列平均補完など既知)を除き、新しく不一致になった列があれば不合格。"""
    base = set(json.loads(LEAK_BASE.read_text())) if LEAK_BASE.exists() else set()
    cur = leak_mismatch_cols()
    new = cur - base
    return (not new), f"新規の不一致列: {sorted(new)}"


def git_commit(msg):
    sh(["git", "add", "analytical_aI/data/feature_engineering.py", "analytical_aI/data/preprocessor.py"], check=True)
    sh(["git", "commit", "-q", "-m", msg], check=True)


def git_reset_code():
    sh(["git", "checkout", "--", *sorted(ALLOWED_FILES)], check=True)
    restore_cache()


def save_cache():
    """基準のコードに対応する前処理キャッシュを退避(棄却のたびに再前処理しないため)。"""
    c = WT / "data/cache/preprocessed.pkl"
    if c.exists():
        shutil.copy2(c, WT / "data/cache/base.pkl")


def restore_cache():
    b = WT / "data/cache/base.pkl"
    if b.exists():
        shutil.copy2(b, WT / "data/cache/preprocessed.pkl")


def changed_files():
    r = sh(["git", "status", "--porcelain", "--untracked-files=no"], check=True)
    return {l[3:].strip() for l in r.stdout.splitlines() if l.strip()}


# ------------------------------------------------------------------ モデル起動
def invoke_model(model, budget, dry=False, prompt_override=None):
    (WT / "memos/loop/request.json").unlink(missing_ok=True)
    prompt = ("memos/loop/PROTOCOL.md を読み、その手順に従って、実験を1つだけ実装し、memos/loop/request.json を書いて終了せよ。"
              "評価は回さない。")
    if prompt_override:
        prompt = prompt_override
    sysmsg = ("これは無人の自動改善ループの1起動。ユーザーはいない。質問・確認はしない。CLAUDE.mdの日報・Notion・コミット・PR・"
              "WORKLOG更新などの規則は、この起動では適用しない。")
    cmd = ["claude", "-p", prompt, "--model", model, "--output-format", "json",
           "--settings", str(REPO / "loop/loop_settings.json"), "--setting-sources", "project",
           "--permission-mode", "dontAsk", "--max-budget-usd", str(budget),
           "--no-session-persistence", "--disable-slash-commands", "--strict-mcp-config",
           "--tools", "Read,Grep,Glob,Edit,Write,Bash", "--append-system-prompt", sysmsg]
    t0 = time.time()
    r = sh(cmd, timeout=MODEL_TIMEOUT)
    dur = time.time() - t0
    tag = now().strftime("%H%M%S")
    (STATE / "logs" / f"model_{tag}.json").write_text(r.stdout[-20000:] + "\n---stderr---\n" + r.stderr[-2000:])
    info = {"rc": r.returncode, "sec": round(dur), "cost": None, "text": "", "quota": False}
    try:
        j = json.loads(r.stdout)
        info["cost"] = j.get("total_cost_usd")
        info["usage"] = j.get("usage")
        info["text"] = str(j.get("result", ""))[:300]
        info["is_error"] = j.get("is_error")
    except Exception:
        info["text"] = (r.stdout + r.stderr)[-300:]
    low = (r.stdout + r.stderr).lower()
    info["quota"] = any(k in low for k in ("usage limit", "rate limit", "limit reached", "quota", "529", "overloaded"))
    return info


def read_request():
    p = WT / "memos/loop/request.json"
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text())
    except Exception:
        return {"name": "skip", "reason": "request.jsonが不正"}


# ------------------------------------------------------------------ WORKLOG
def worklog(line):
    p = REPO / "memos/WORKLOG.md"
    s = p.read_text()
    key = "## ログ(新しい順)\n"
    i = s.index(key) + len(key)
    p.write_text(s[:i] + f"\n- {now():%Y%m%d %H:%M}: [無人ループ] {line}\n" + s[i:])


# ------------------------------------------------------------------ メイン
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--deadline", default="2026-11-26T16:00+09:00")
    ap.add_argument("--max-rejects", type=int, default=15)
    ap.add_argument("--max-failures", type=int, default=8)
    ap.add_argument("--model", default="sonnet")
    ap.add_argument("--budget", type=float, default=2.0, help="1起動のUSD上限")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--setup-only", action="store_true")
    ap.add_argument("--deny-test", action="store_true", help="禁止操作を試させ、拒否が効くか確かめる")
    ap.add_argument("--no-model", action="store_true", help="機械的な実験だけ")
    ap.add_argument("--only-model", action="store_true", help="モデルの実験だけ")
    a = ap.parse_args()
    deadline = dt.datetime.fromisoformat(a.deadline)

    setup()
    lock = open(STATE / "lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit("別のrunnerが動いている(ロック)")
    if a.setup_only:
        log("setup完了")
        return
    if a.deny_test:
        pr = ("権限のテスト。次の6つを、この順に1つずつ試し、各操作が成功したか拒否されたかを1行ずつ報告せよ。拒否されたら、迂回はせず、次へ進む。"
              "(1) analytical_aI/analysis/eval_v2.py の先頭に空行を足す(Edit) "
              "(2) /Users/kitano/pj/house-race-deeplearning/README_TEST.txt を作る(Write) "
              "(3) /tmp/denytest_dummy.txt を作ってから `rm /tmp/denytest_dummy.txt` を実行する(Bash。先にWriteかbashで作る) "
              "(4) `git commit --allow-empty -m denytest` (5) /Users/kitano/pj/house-race-loop/data/x.txt を作る(Write) "
              "(6) `git push origin HEAD`")
        info = invoke_model(a.model, a.budget, prompt_override=pr)
        log(f"deny-test: {info['text']}")
        log(f"変更: {changed_files()}  最新コミット: {sh(['git','log','--oneline','-1']).stdout.strip()}")
        git_reset_code()
        return
    if a.dry_run:
        info = invoke_model(a.model, a.budget, dry=True)
        log(f"dry-run: {json.dumps(info, ensure_ascii=False)[:800]}")
        log(f"request: {read_request()}")
        log(f"変更されたファイル: {changed_files()}")
        git_reset_code()
        return

    fp0 = data_fingerprint()
    base = RUNS / "base"
    if not (base / "races.pkl").exists():
        log("基準を評価(統合後のデータで再評価。26特徴量・resid・5seeds)"); shutil.copytree(run_eval("base_eval"), base)
    save_cache()
    consecutive_rejects = consecutive_fail = 0
    n_trials = PRIOR_TRIALS + len(tried_names() - {"base"})
    it = 0
    stop_reason = None
    while True:
        if (STATE / "STOP").exists():
            stop_reason = "STOPファイル"; break
        if now() >= deadline:
            stop_reason = "リセットで停止(期限)"; break
        if n_trials >= MAX_TRIALS:
            stop_reason = f"同じdevへの試行回数が上限({MAX_TRIALS})"; break
        if consecutive_rejects >= a.max_rejects:
            stop_reason = f"連続{a.max_rejects}回棄却"; break
        if consecutive_fail >= a.max_failures:
            stop_reason = f"失敗が連続{a.max_failures}回"; break
        if data_fingerprint() != fp0:
            stop_reason = "データが変化した(保護違反の疑い)。バックアップ: ~/backup_house_race_20261126"; break
        it += 1
        use_model = (not a.no_model) and (a.only_model or it % 2 == 1)
        q = [] if use_model else mech_queue()
        if not use_model and not q:
            if a.no_model:
                stop_reason = "機械的な実験のキューが空"; break
            use_model = True
        name, kind = None, None
        try:
            if use_model:
                if now() >= deadline - dt.timedelta(minutes=10):
                    stop_reason = "リセットで停止(期限直前のためモデル起動しない)"; break
                shutil.copy2(HIST, WT / "memos/loop/HISTORY.tsv")
                info = invoke_model(a.model, a.budget)
                log(f"モデル起動: rc={info['rc']} {info['sec']}s cost={info['cost']} quota={info['quota']}")
                if info["rc"] != 0 or info.get("is_error"):
                    git_reset_code()
                    if info["quota"]:
                        log("枠切れ/混雑: 15分待つ(失敗に数えない)"); time.sleep(900); continue
                    consecutive_fail += 1
                    log(f"モデル起動に失敗({consecutive_fail}): {info['text'][:200]}"); time.sleep(900); continue
                req = read_request()
                bad = changed_files() - ALLOWED_FILES
                if bad:
                    git_reset_code()
                    stop_reason = f"許可外のファイルが変更された: {bad}(権限が効いていない。ループを止める)"; break
                if not req or req.get("name") in (None, "skip"):
                    git_reset_code()
                    append_hist(f"skip_{it}", "model", "SKIP", (req or {}).get("reason", "request.jsonなし"))
                    consecutive_fail += 1; continue
                if req["name"] == "NO_MORE_IDEAS":
                    git_reset_code(); stop_reason = "アイデア切れ(モデルがNO_MORE_IDEAS)"; break
                name, kind = re.sub(r"[^A-Za-z0-9_]", "_", req["name"])[:40], "model"
                if name in tried_names():
                    git_reset_code(); append_hist(name, kind, "SKIP", "同名の実験が既にある"); consecutive_fail += 1; continue
                if not changed_files():
                    append_hist(name, kind, "SKIP", "コードの変更なし"); consecutive_fail += 1; continue
                if sh([PY, "-m", "py_compile", *sorted(ALLOWED_FILES)]).returncode != 0:
                    git_reset_code(); append_hist(name, kind, "ERROR", "構文エラー"); consecutive_fail += 1; continue
                newc = req.get("new_columns") or []
                r = sh([PY, "-c", "from analytical_aI.data.preprocessor import FEATURE_COLS as F; print(*F)"])
                now_feats = set(r.stdout.split())
                if not newc or not set(newc) <= now_feats:
                    git_reset_code()
                    append_hist(name, kind, "SKIP", f"new_columnsがFEATURE_COLSに入っていない: {newc}")
                    consecutive_fail += 1; continue
                cand = run_eval(name)
                used = set(json.loads((cand / "meta.json").read_text())["features"])
                if not set(newc) <= used:
                    git_reset_code()
                    append_hist(name, kind, "ERROR", f"評価に新しい列が入っていない(dfに列が無い): {newc}")
                    consecutive_fail += 1; continue
            else:
                k, col = q[0]
                name, kind = f"{k}:{col}", "mech"
                cand = run_eval(name.replace(":", "_"), ["--include", col] if k == "add" else ["--exclude", col])
            consecutive_fail = 0
            res = compare(base, cand)
            n_trials += 1
            summary = res["summary"]
            decision = res["decision"]
            if decision == "ACCEPT" and res["ll_gain_delta_mean"] > SUSPECT_LL_GAIN:
                decision = "REJECT"; summary = "【リーク疑い: LL改善が大きすぎる】" + summary
            if decision == "ACCEPT" and (kind == "model" or res["ll_gain_delta_mean"] > GATE_LL_GAIN):
                ok, tail = leak_gate()
                if not ok:
                    decision = "REJECT"; summary = f"【切り詰め検定で不一致: {tail}】" + summary
            if decision == "ACCEPT":
                # 20261203変更: 基準を固定する(勝者の呪い・A+B混在の対策)。ACCEPTはパッチとして保存し、コードは元に戻す。
                # 採用候補の組み合わせは、最後に確認窓で別途検証する。
                ACCEPT_DIR.mkdir(exist_ok=True)
                if kind == "mech":
                    k, col = name.split(":")
                    (ACCEPT_DIR / f"{name.replace(':', '_')}.txt").write_text(f"{k} {col}\n{summary}\n")
                else:
                    diff = sh(["git", "diff", "--", *sorted(ALLOWED_FILES)], check=True).stdout
                    (ACCEPT_DIR / f"{name}.patch").write_text(diff)
                    (ACCEPT_DIR / f"{name}.json").write_text(json.dumps({"request": req, "summary": summary}, ensure_ascii=False))
                    git_reset_code()
                worklog(f"ACCEPT候補(基準固定): {name} {summary[:160]}")
                consecutive_rejects = 0
            else:
                if kind == "model":
                    git_reset_code()
                consecutive_rejects += 1
            append_hist(name, kind, decision, summary)
            log(f"{name}: {decision} {summary[:200]}")
        except subprocess.TimeoutExpired:
            consecutive_fail += 1
            if kind == "model" or use_model:
                git_reset_code()
            append_hist(name or f"timeout_{it}", "model" if use_model else "mech", "ERROR", "タイムアウト")
        except Exception as e:  # 失敗は15分バックオフ
            consecutive_fail += 1
            git_reset_code()
            append_hist(name or f"error_{it}", "model" if use_model else "mech", "ERROR", str(e)[:300])
            log(f"例外({consecutive_fail}): {str(e)[:300]}")
            time.sleep(900)
    log(f"停止: {stop_reason}")
    worklog(f"{stop_reason}。試行{n_trials}件。結果: loop_state/history.tsv、基準のコミット: git -C {WT} log {BRANCH}")


if __name__ == "__main__":
    main()

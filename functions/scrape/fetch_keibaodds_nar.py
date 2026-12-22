"""
keibaodds.com 【NAR版】時系列オッズ スクレイパー（Stage1: 生JSON保存）。保存先 keibaoddsRawJsonData_nar/
使い方: python3 fetch_keibaodds_nar.py K N  (JRA版と同じ。日付は新しい順、i%N==K担当)

(以下はJRA版の説明)

取得内容:
  - 2021-05-01 〜 直近の全JRAレース
  - 各馬の時系列単勝オッズ（前日朝 〜 確定まで約20時点）
  - 馬連・馬単・三連複・三連単の確定オッズも含む

保存先: functions/scrape/keibaoddsRawJsonData_full/YYYY-MM-DD.json
  （1ファイル = 1開催日の全レース。ページを全部たどって race_info を結合する）

注意: APIは1ページ=2レースしか返さない（page=1 だけだと1日2レース）。
  その日のレース数は total_count。page=1..ceil(total_count/2) を取得する。
  旧版（page=1のみ）の保存先 keibaoddsRawJsonData/ は触らない。

Stage2（parse）は別スクリプトで行う。
"""

import json
import os
import time
import sys
import requests

BASE_URL   = "https://keibaodds.com/odds"
HEADERS    = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Referer":    "https://keibaodds.com/nar",
    "Accept":     "application/json, text/plain, */*",
}
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "keibaoddsRawJsonData_nar")
SLEEP_SEC  = 2.0   # サーバー負荷軽減


def fetch_date_list() -> list[str]:
    # DATES_FILE(1行1日 YYYY-MM-DD)があれば、その日だけを対象にする(fetch_keibaodds_gap.py が使う)
    if os.environ.get("DATES_FILE"):
        return sorted(set(open(os.environ["DATES_FILE"], encoding="utf-8").read().split()), reverse=True)
    # 手元の race_dates.json から NAR(場コード>10)の開催日を、新しい順に(2021-05〜)
    p = os.path.join(os.path.dirname(__file__), "..", "..", "data", "race_dates.json")
    rd = json.load(open(p))
    ds = {f"{v[:4]}-{v[4:6]}-{v[6:8]}" for k, v in rd.items() if int(k[4:6]) > 10 and v >= "20210501"}
    return sorted(ds, reverse=True)


def fetch_page(race_date: str, page: int) -> dict:
    # 429/503は間隔を倍々に空けて再試行(30s,60s,120s,240s)。それでもだめなら例外
    wait = 30
    for attempt in range(5):
        resp = requests.get(BASE_URL, headers=HEADERS, params={
            "page": page, "race_kind": "nar", "race_date": race_date,
        }, timeout=90)
        if resp.status_code in (429, 503) and attempt < 4:
            print(f"  {resp.status_code}: {wait}s待って再試行", flush=True)
            time.sleep(wait); wait *= 2
            continue
        resp.raise_for_status()
        return resp.json()


def fetch_date(race_date: str) -> dict:
    """全ページを取得して jra_info.race_info を結合した1日分のdictを返す"""
    first = fetch_page(race_date, 1)
    if not (first.get("nar_info") or {}).get("race_info"):
        return None   # その日のNARデータなし(サイト側の欠け)
    total = int(first.get("total_count") or 0)
    races = list(first["nar_info"]["race_info"])
    seen = {r["link_info"]["netkeiba"] for r in races}
    page = 1
    while len(seen) < total:
        page += 1
        time.sleep(SLEEP_SEC)
        data = fetch_page(race_date, page)
        ri = (data.get("nar_info") or {}).get("race_info")
        if not ri:   # 最終ページを過ぎるとrace_infoがnullになる(total_countと重複で数が合わない日がある)
            break
        new = [r for r in ri if r["link_info"]["netkeiba"] not in seen]
        if not new:
            break
        for r in new:
            seen.add(r["link_info"]["netkeiba"])
        races += new
    first["nar_info"]["race_info"] = races
    return first


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    print("取得可能日付を確認中...", flush=True)
    dates = fetch_date_list()
    if os.environ.get('REV'):   # 古い日付から取る(新しい順で動いている別プロセスと重ならない。真ん中で出会う)
        dates = dates[::-1]
    # 並列実行: `fetch_keibaodds.py K N` で、日付のうち i%N==K のものだけ担当(引数は必ず明示)
    if len(sys.argv) == 3:
        k, n = int(sys.argv[1]), int(sys.argv[2])
        dates = [d for i, d in enumerate(dates) if i % n == k]
    print(f"担当: {sys.argv[1:] or '全部'}", flush=True)
    print(f"対象: {len(dates)}日分 ({dates[-1]} 〜 {dates[0]})", flush=True)

    skipped = saved = errors = 0

    for i, race_date in enumerate(dates, 1):
        out_path = os.path.join(OUTPUT_DIR, f"{race_date}.json")

        if os.path.exists(out_path):
            skipped += 1
            if skipped <= 3 or i == len(dates):
                print(f"[{i:3d}/{len(dates)}] {race_date} スキップ（既存）")
            elif skipped == 4:
                print("  ... 既存ファイルをスキップ中 ...")
            continue

        try:
            data = fetch_date(race_date)
            if data is None:
                print(f"[{i:3d}/{len(dates)}] {race_date} データなし", flush=True)
                if os.environ.get("DATES_FILE"):  # 再実行で同じ日を問い合わせないよう記録
                    with open(os.path.join(OUTPUT_DIR, "_nodata.txt"), "a", encoding="utf-8") as f:
                        f.write(race_date + "\n")
                consecutive_err = 0
                time.sleep(SLEEP_SEC)
                continue
            races = data["nar_info"]["race_info"]  # 全ページ結合後
            with open(out_path + ".tmp", "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
            os.replace(out_path + ".tmp", out_path)  # 途中で止まっても、書きかけを「取得済み」にしない
            print(f"[{i:3d}/{len(dates)}] {race_date} 保存 ({len(races)}レース)", flush=True)
            saved += 1
        except Exception as e:
            print(f"[{i:3d}/{len(dates)}] {race_date} エラー: {e}", flush=True)
            errors += 1
            time.sleep(60)  # 障害時は長めに休む
            consecutive_err = locals().get("consecutive_err", 0) + 1
            if consecutive_err >= 5:
                print("5日連続エラー。取得元を休ませるため停止(再実行で再開)", flush=True)
                break
        else:
            consecutive_err = 0

        time.sleep(SLEEP_SEC)

    print(f"\n完了: 保存={saved} スキップ={skipped} エラー={errors}")


if __name__ == "__main__":
    main()

import os
import json
import hashlib
import pickle
from pathlib import Path
import pandas as pd

from .preprocessor import preprocess_data

_CACHE_DIR = Path(__file__).parent.parent.parent / "data" / "cache"
_CACHE_FILE = _CACHE_DIR / "preprocessed.pkl"
_THIS_DIR   = Path(__file__).parent


def _cache_key(data_path: str) -> str:
    """前処理コード + データ状態のハッシュ。いずれかが変わるとキャッシュ無効化。"""
    h = hashlib.md5()
    # preprocessor.py と feature_engineering.py の両方をハッシュ
    # preprocessor.py にはばんえい・障害除外などの前処理フィルターが含まれる
    for fname in ("preprocessor.py", "feature_engineering.py",):
        p = _THIS_DIR / fname
        if p.exists():
            h.update(p.read_bytes())
    # racedata の最新ファイルのタイムスタンプ
    try:
        mtimes = [os.path.getmtime(os.path.join(data_path, f))
                  for f in os.listdir(data_path) if f.endswith(".json")]
        h.update(str(max(mtimes)).encode())
    except Exception:
        pass
    # 血統データのタイムスタンプ（統合済みを優先、なければ個別）
    for pedigree in [
        _THIS_DIR.parent.parent / "functions/scrape/pedigree.json",
        _THIS_DIR.parent.parent / "functions/scrape/keibalab/pedigree.json",
    ]:
        if pedigree.exists():
            h.update(str(pedigree.stat().st_mtime).encode())
            break
    return h.hexdigest()


def _load_cache(data_path: str):
    if not _CACHE_FILE.exists():
        return None, None
    try:
        with open(_CACHE_FILE, "rb") as f:
            cached = pickle.load(f)
        if cached.get("key") == _cache_key(data_path):
            return cached["df"], cached["key"]
    except Exception:
        pass
    return None, None


def _save_cache(df: pd.DataFrame, data_path: str, key: str):
    _CACHE_DIR.mkdir(parents=True, exist_ok=True)
    with open(_CACHE_FILE, "wb") as f:
        pickle.dump({"key": key, "df": df}, f, protocol=5)


def load_and_process_race_data(data_path: str) -> list[dict]:
    """
    指定されたディレクトリから全てのレースデータを読み込み、
    race_info の各フィールドを各馬のレコードに展開して単一リストに変換する。

    JSONフォーマット:
        { "race_id": "...", "race_info": {...}, "horses": [...] }
    """
    print(f"📂 Reading data from: {data_path}")
    all_horse_data = []

    try:
        files = os.listdir(data_path)

        for file_name in files:
            if not file_name.endswith(".json"):
                continue

            file_path = os.path.join(data_path, file_name)
            with open(file_path, "r", encoding="utf-8") as f:
                single_race_data = json.load(f)

            # --- 新フォーマット: {"race_id": ..., "race_info": {...}, "horses": [...]} ---
            if isinstance(single_race_data, dict) and "horses" in single_race_data:
                race_id = single_race_data.get("race_id", os.path.splitext(file_name)[0])
                race_info = single_race_data.get("race_info", {})

                for horse_result in single_race_data["horses"]:
                    record = horse_result.copy()
                    record["race_id"] = race_id
                    # race_info のフィールドをフラットに追加
                    record["track_type"] = race_info.get("track_type")
                    record["direction"] = race_info.get("direction")
                    record["distance"] = race_info.get("distance")
                    record["weather"] = race_info.get("weather")
                    record["track_condition"] = race_info.get("track_condition")
                    pace = race_info.get("pace") or {}
                    record["race_first_3f"] = pace.get("first_3f")
                    record["race_last_3f"] = pace.get("last_3f")
                    all_horse_data.append(record)

            # --- 旧フォーマット: [horse, horse, ...] の配列 ---
            elif isinstance(single_race_data, list):
                race_id = os.path.splitext(file_name)[0]
                for horse_result in single_race_data:
                    horse_result["race_id"] = race_id
                    all_horse_data.append(horse_result)

    except FileNotFoundError:
        print(f"[Error] Directory not found: {data_path}")
    except Exception as e:
        print(f"[Error] Failed to read or process data: {e}")

    print(f"✅ Successfully loaded data for {len(all_horse_data)} horses.")
    return all_horse_data


def load_and_preprocess_data(data_path: str, use_cache: bool = True) -> tuple[pd.DataFrame, list[int]]:
    """データ読み込みから前処理まで一括で行う。キャッシュがあれば再利用。"""
    if use_cache:
        cached_df, key = _load_cache(data_path)
        if cached_df is not None:
            print(f"✅ キャッシュから読み込み（前処理スキップ）: {len(cached_df)} 件")
            group_data = cached_df.groupby("race_id", sort=False).size().tolist()
            return cached_df, group_data

    raw_data = load_and_process_race_data(data_path)
    if not raw_data:
        print("生データが見つからなかったため、空のDataFrameを返します。")
        return pd.DataFrame(), []

    df, group_data = preprocess_data(raw_data)

    if use_cache:
        key = _cache_key(data_path)
        _save_cache(df, data_path, key)
        print(f"💾 前処理キャッシュを保存: {_CACHE_FILE}")

    return df, group_data


def load_and_split_data(data_path: str, train_ratio: float = 0.8) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    全データを一括で前処理したあと、race_id昇順でtrain/unseenに分割して返す。
    騎手勝率は shift(1) ベースのローリング集計のため全データで一括処理してよい。

    Returns:
        tuple[pd.DataFrame, pd.DataFrame]: (学習用df, 未知データdf)
    """
    df, _ = load_and_preprocess_data(data_path)
    if df.empty:
        return pd.DataFrame(), pd.DataFrame()

    unique_races = sorted(df['race_id'].unique())
    split_idx    = int(len(unique_races) * train_ratio)

    train_df  = df[df['race_id'].isin(unique_races[:split_idx])].copy()
    unseen_df = df[df['race_id'].isin(unique_races[split_idx:])].copy()

    print(f"> 学習用: {train_df['race_id'].nunique()} レース / 未知データ: {unseen_df['race_id'].nunique()} レース")
    return train_df, unseen_df

# CLAUDE.md — 競馬予測AI 開発規約

## プロジェクト概要

LGBMRanker（LambdaRank）による競馬単勝・複勝回収率最大化。
ばんえい競馬・障害競走は除外済み。現在のベースライン: **89.99% ± 3.27%**。

---

## ファイルマップ

| パス | 役割 |
|------|------|
| `memos/STATUS.md` | **現在の状態**（ベストROI・採用戦略・主要パラメータ） |
| `memos/TASKS.md` | **タスクキュー**（優先順、完了したら削除） |
| `memos/logs/YYYYMMDD_HHMM_*.md` | 評価実行ごとの成果報告（JST） |
| `memos/features/active.md` | 採用中26特徴量と採用理由 |
| `memos/features/dropped.md` | 不採用特徴量の墓場 |
| `analytical_aI/analysis/` | 評価スクリプト群 |
| `analytical_aI/data/preprocessor.py` | 特徴量定義・除外フィルター |
| `analytical_aI/data/feature_engineering.py` | 特徴量計算ロジック |
| `logs/nohup_*.out` | nohup実行ログ |

---

## 開発サイクル（1タスクずつ）

1. `memos/TASKS.md` から最優先タスクを1つ選ぶ
2. 実装・評価を実行する（評価は nohup でバックグラウンド）
3. 結果が出たら `memos/logs/YYYYMMDD_HHMM_*.md` に成果報告を書く
4. ユーザーが確認・OKを出す
5. コミット後に以下を更新する:
   - `memos/STATUS.md`: ベストROI・採用戦略を更新
   - `memos/TASKS.md`: 完了タスクを「✅ 完了済み」セクションに移動（削除ではなく移動）
   - `memos/features/dropped.md`: 不採用特徴量を追記

**同じ実験を二度しないために**: 完了タスクは必ず結果付きでTASKS.mdの完了セクションに残す。
新データ追加時など再実験が必要な場合は「再実験」として新タスクを追加する。

---

## 評価実行コマンド

```bash
# 単勝ベースライン（20 seeds）
nohup .venv/bin/python3 -m analytical_aI.analysis.evaluate > logs/nohup_evaluate_YYYYMMDD.out 2>&1 &

# 複勝 v1
nohup .venv/bin/python3 -m analytical_aI.analysis.evaluate_fukusho > logs/nohup_fukusho_v1_YYYYMMDD.out 2>&1 &

# 特徴量コンボサーチ（Phase1: NDCG@3、Phase2: ROI）
nohup .venv/bin/python3 -m analytical_aI.analysis.feature_combo_search > logs/nohup_combo_YYYYMMDD.out 2>&1 &
```

結果確認:
```bash
grep -v "Warning\|is set\|will be ignored\|Current value" logs/nohup_XXX.out | tail -20
```

---

## ログファイル命名規則

`memos/logs/YYYYMMDD_HHMM_<概要>.md`（JST）

例: `20260628_2015_fukusho_v1_clean.md`

---

## 成果報告フォーマット（memos/logs/ に書く）

```markdown
# YYYYMMDD HH:MM — <タイトル>

## 結果
- 戦略: xxx
- ROI: XX.XX% ± X.XX%（N seeds）
- 比較: ベースライン XX.XX%（Δ= ±X.XX%）
- 判定: ✅ 採用 / ❌ 不採用

## 実行条件
- データ: ばんえい除外, 障害除外, XX,XXX レース
- モデル: LGBMRanker, 26特徴量, HP=20260521ベスト
- ログ: logs/nohup_XXX.out

## 考察
（なぜこの結果になったか、次に試すべきこと）
```

---

## 特徴量追加の判断基準

- Phase1（NDCG@3）でベースライン超えた候補のみ Phase2（ROI, 20 seeds）へ
- Phase2 で 89.99% + 1σ（= 93.26%）超えなければ不採用
- 不採用は `memos/features/dropped.md` に追記

---

## キャッシュについて

- `data/cache/preprocessed.pkl` に前処理結果をキャッシュ
- `preprocessor.py` または `feature_engineering.py` を変更したらキャッシュが自動無効化される
- 手動削除: `rm data/cache/preprocessed.pkl`

---

## 除外済みデータ

- **ばんえい競馬**: `venue_code == "65"`（帯広、ドラフト競技で別物）
- **障害競走**: レース内最小 `time <= 160s` でフィルター

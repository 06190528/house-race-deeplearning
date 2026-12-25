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
| `memos/features/active.md` | 採用中28特徴量(26+暦2列)と採用理由 |
| `memos/features/dropped.md` | 不採用特徴量の墓場 |
| `analytical_aI/analysis/` | 評価スクリプト群 |
| `analytical_aI/data/preprocessor.py` | 特徴量定義・除外フィルター |
| `analytical_aI/data/feature_engineering.py` | 特徴量計算ロジック |
| `logs/nohup_*.out` | nohup実行ログ |

---

## 思考メモとチャットの引き継ぎ（常に守る）

- `memos/WORKLOG.md` に「現在地・タスク・発見・ログ」を常に書く。重要な判断・発見・タスクの区切りのたびに更新する（チャットで言うだけにしない）
- **新しいチャットを始めたら、最初に `memos/WORKLOG.md` → `memos/STATUS.md` → `memos/TASKS.md` を読む**。これで前のチャットの内容を100%引き継げる状態を保つ
- キリのいいタイミング（1タスク完了・コミット後・長い調査の後・コンテキストが重くなった時）に、Claudeから「WORKLOGを更新したので、新しいチャットへ移りませんか」と提案する
- 開発体制: メインSonnet / advisor Opus（特徴量の仮説・リーク・評価設計・最終diff） / 調査Haiku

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

## スクレイピング規約

新規データをスクレイピングする際は、以下の2段階方式を徹底する。

### 段階1: 生HTML保存（クリーニングのみ）
- 不要な部分（`<script>`, `<style>`, 広告タグ等）を除去した**クリーンHTML**をそのまま保存
- 特定の値だけを抜き出して捨てない。後から何でも抽出できる状態を維持する
- 保存先: `functions/scrape/<データ種別>RawHtmlData/<race_id>.html`

### 段階2: 必要データの抽出（別スクリプト）
- 保存済みHTMLから必要なフィールドだけをパースして JSON/CSV に変換
- 保存先: `data/<データ名>.json`
- 抽出スクリプト: `functions/scrape/parse_<データ名>.py`

### 理由
- 将来「別の情報も欲しい」となったとき、再スクレイピング不要
- parse スクリプトだけ書き直せば新しい特徴量を追加できる
- `parse_race_grade.py` がこのパターンの参考実装

### 既存のパターン
| HTMLデータ | 件数 | 抽出済み |
|------------|------|---------|
| `raceRawHtmlData/` | 87,429件 | race_grade, race_dates |
| `shutubaRawHtmlData/` | 18,272件 | 未抽出（出馬表） |

---

## データの置き場所（Macを圧迫しない。20261223〜）

- **ユーザーの意向（20261223）**: このプロジェクトは重すぎるので、Macのストレージを圧迫させない。**基本的に何でもWindowsへ送る**。Windows側の容量は自由に使ってよい（ただし `mac-storage` の中だけ。空き容量は確認する）
- **Macでの取得はやめ、Windowsだけにした（20261223）**。Macの `yahoo-keiba-watch` と `keibabook-watch` は停止済みで、再登録しない
- **重いデータの正本は Windows（kenkyu-server）**。Macに置くのは、コード・memos・models・数MBまでの結果だけ
- 新しい取得（スクレイピング）は **Windowsでだけ動かす**。Macで同じ取得を並行して走らせない
- 前処理・特徴量の表・学習もWindowsで行い、Macへはログと要約だけ持ってくる。Macに一時的に取り寄せた50MB超のファイルは、使い終わったら消す（Windowsに同じMD5の控えがあるものだけ）
- Macの古いデータをWindowsへ移す: `python3 functions/scrape/offload_archive.py send <フォルダ>`（圧縮1ファイルで保管し、全ファイルのMD5を照合。同名の別ファイルを上書きしない）。消す直前に `same` で変化が無いことを確認し、**消すのはユーザーの了承後**。戻し方は同スクリプトの先頭
- 保管先の一覧は `OFFLOAD.md` と `logs/offload_archive.tsv`
- 取得した HTML は、まず生のまま保存し、毎日4時に `functions/scrape/shrink_html.py`(Windows のタスク `house-race-shrink-html`)がまとめて掃除(Yahoo の共通メニュー・フッターと字下げ)と透過圧縮をする。取得側には掃除を入れない

---

## 除外済みデータ

- **ばんえい競馬**: `venue_code == "65"`（帯広、ドラフト競技で別物）
- **障害競走**: レース内最小 `time <= 160s` でフィルター

---

## 自律で進めるとき（ML・バックテスト向けの補足）

共通の手順は `/Users/kitano/pj/AUTONOMOUS_DEV_GUIDE.md`（決める前の批判・情報源の確からしさの評価・調査の手順）。§6・§10 はFlutter用なので読み替える。以下はこのリポジトリ固有で、食い違えばこちらが優先。

- **決定の記録**: 中以上の決定は、案・批判（失敗シナリオ/反証/前提/可逆性）・決定・覆す条件を `memos/WORKLOG.md` の「ログ」に1〜3行で残す
- **リーク検査を毎回やる**: 特徴量・集計を触ったら、「その行の予測時点で本当に知り得る情報か」を、(1)日付順で並んでいるか (2)同一レース内の他馬の結果を見ていないか (3)確定オッズ等、実運用で取れない値でないか、の3点で確認する
- **評価の解釈**: ROIの±std（20 seeds）はモデル乱数のぶれで、レースの運のぶれではない。差が小さい時は「改善」と言わない。リーク修正でROIが下がるのは正常（偽の改善が消えただけ）で、不採用理由にしない
- **変更は1つずつ、同じ条件で比べる**: 同一seed・同一分割。複数の修正を混ぜて測らない（どれが効いたか分からなくなる）
- **外部情報（他者の成績、記事、友人の話）は確からしさC**: 検証条件（期間・時系列分割・オッズの種類・買い目の絞り込み）が不明なら、根拠にせず仮説として扱う
- **取り消せない操作**（push・Notion公開・データ削除）は、最後にまとめて確認する

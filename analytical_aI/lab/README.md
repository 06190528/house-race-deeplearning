# 学習方法の実験台(20261225)

Windows の `work_lab` で動かす。土台は表示5分前のオッズ(work_t5)、NAR、B2 の208列。登録は `memos/prereg_lab_20261225.md`。

| ファイル | 役割 |
|---|---|
| lab.sh | Mac から送って起動(`run`)、ログ(`log`)、状況(`st`) |
| labkit.py | `export` でデータ作成、窓・比較(`compare`)。窓4・5は `LAB_CONFIRM=1` の時だけ |
| train.py | LightGBM(市場からの残差)。`add=mt` で列を足す。`obj=`/`refit=`/`lpk=`/`half=`/`rel=` |
| build_multi.py | 他券種の売れ方 mt、単勝の軌跡 tj(発走5分以上前のみ)。build_multi10.py は10分以上前の点検用 |
| nn.py / nnmt.py / linear.py | 別種のモデル(nnmt は mt 入りの NN) |
| stack.py | 検証10%で重みを決める合成と比較 |
| batch_rating.py, brf.py, extract_ids.py | 毎日まとめて解き直すレーティング |
| confirm_*.py | 後半2窓(1回だけ)の実行 |

次の候補(選定用のみ): `batch_rating.py` ×4 → `brf.py brg brg t365 m365 t90 l365` → `train.py mtbr ... add=mt,brg` と `nnx.py nnbr <窓> mt,brg`。`leak_br.py` は切り詰め検査。

最終案の再現: `train.py mt <窓> 100,101,102,103,104 add=mt` → `nnmt.py <窓>` → `stack.py <名前> <窓> mt:100-101-102-103-104+nnmt`

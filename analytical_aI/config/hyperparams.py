# LGBMRanker ハイパーパラメータ（一元管理）
#
# BEST_HP: hyperparameter_search（20260521）ベスト
#   ばんえい込みデータで最適化。クリーンデータ（55k）での再チューニングは TASKS.md 参照。
#
# 全スクリプトはこのファイルから BEST_HP をインポートして使う。
# HPを更新した場合はここを変更するだけで全スクリプトに反映される。

BEST_HP: dict = {
    "num_leaves":        125,
    "learning_rate":     0.013253,
    "min_child_samples": 45,
    "feature_fraction":  0.5523,
    "bagging_fraction":  0.6721,
    "bagging_freq":      5,
    "lambda_l1":         0.5521,
    "lambda_l2":         0.4723,
}

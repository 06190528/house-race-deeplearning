#!/usr/bin/env Rscript
# 枠番(post position)バイアスの統計的検証
#
# 背景:
#   data_scientist/20260922_investigation_notes.md §8 で事前登録した実験計画に基づく。
#   中央競馬の枠順は抽選で決まり馬の実力と独立に割り当てられるため、
#   frame_number<=4(内枠) / 5-8(外枠) の2群比較は疑似ランダム化比較として扱える。
#
# 仮説(実行前に明文化, §8.3):
#   H0(会場ごと): 枠番グループ(内枠/外枠)と複勝有無は独立である
#   H0(全体)    : 枠番グループの複勝率への効果は会場によらず一定(交互作用なし)
#   有意水準 alpha = 0.05 (共通)
#
# データ: build_frame_bias_db.py が作成した data/cache/frame_bias_analysis.db
#         (races, horses テーブル。前処理: ばんえい・障害・distanceバグ除外、
#          対象4会場: 小倉芝1200/福島芝1200/東京芝1400/中京芝1400)
#
# SQL/R分業(§8.6):
#   crosstab集計はSQL(GROUP BY)、検定(chisq.test/aov/power.*)はRで実施
#
# 実行:
#   Rscript analytical_aI/analysis/frame_bias_test.R

suppressWarnings(suppressMessages({
  if (!requireNamespace("DBI", quietly = TRUE)) install.packages("DBI", repos = "https://cloud.r-project.org")
  if (!requireNamespace("RSQLite", quietly = TRUE)) install.packages("RSQLite", repos = "https://cloud.r-project.org")
  library(DBI)
  library(RSQLite)
}))

script_args <- commandArgs(trailingOnly = FALSE)
script_path <- sub("^--file=", "", script_args[grep("^--file=", script_args)])
project_root <- normalizePath(file.path(dirname(script_path), "..", ".."))
db_path <- file.path(project_root, "data", "cache", "frame_bias_analysis.db")
report_path <- file.path(project_root, "memos", "reports", "20260922_frame_bias_venue_interaction.md")

alpha <- 0.05
venues <- c("小倉", "福島", "東京", "中京")

cat("=== 1. SQLite接続 ===\n")
con <- dbConnect(RSQLite::SQLite(), db_path)

# ---- 会場ごとのSQL集計 (GROUP BY) ----
cat("\n=== 2. SQL集計: 会場別 枠番グループ x 複勝/勝利 クロス集計 ===\n")
venue_crosstabs <- list()
for (v in venues) {
  q <- sprintf("
    SELECT frame_group, is_place, is_win, COUNT(*) AS n
    FROM horses
    WHERE venue_name = '%s'
    GROUP BY frame_group, is_place, is_win
  ", v)
  venue_crosstabs[[v]] <- dbGetQuery(con, q)
  cat(sprintf("\n--- %s ---\n", v))
  print(venue_crosstabs[[v]])
}

# ---- 検定用ヘルパー: 2x2表を作って chisq.test + power.prop.test ----
run_two_prop_test <- function(df, outcome_col) {
  # df: frame_group, is_place/is_win, n の集計済みデータ
  agg <- aggregate(n ~ frame_group + get(outcome_col), data = df, sum)
  names(agg)[2] <- "outcome"
  tab <- xtabs(n ~ frame_group + outcome, data = agg)
  tab <- tab[c("inner", "outer"), c("0", "1")]  # 行=群, 列=(非該当,該当)

  chi <- chisq.test(tab, correct = TRUE)

  n_inner <- sum(tab["inner", ])
  n_outer <- sum(tab["outer", ])
  p_inner <- tab["inner", "1"] / n_inner
  p_outer <- tab["outer", "1"] / n_outer

  # 観測された比率・実際のnでの検出力(post-hoc power)。
  # 事前にサンプルサイズを設計したわけではなく、既存データの件数で
  # どの程度の効果まで検出できていたかを確認する目的(§8.5参照)。
  pw <- tryCatch(
    power.prop.test(n = (n_inner + n_outer) / 2, p1 = p_inner, p2 = p_outer, sig.level = alpha),
    error = function(e) NULL
  )

  list(
    table = tab, chi2 = unname(chi$statistic), p_value = chi$p.value,
    n_inner = n_inner, n_outer = n_outer,
    p_inner = p_inner, p_outer = p_outer, diff_pt = (p_inner - p_outer) * 100,
    power = if (is.null(pw)) NA else pw$power
  )
}

cat("\n=== 3. 会場別カイ二乗検定 + 検出力 (複勝率, is_place) ===\n")
place_results <- list()
for (v in venues) {
  res <- run_two_prop_test(venue_crosstabs[[v]], "is_place")
  place_results[[v]] <- res
  cat(sprintf(
    "%s: 内枠複勝率=%.2f%% 外枠複勝率=%.2f%% 差=%.2fpt chi2=%.2f p=%.4g power=%.3f\n",
    v, res$p_inner * 100, res$p_outer * 100, res$diff_pt, res$chi2, res$p_value, res$power
  ))
}

cat("\n=== 4. 会場別カイ二乗検定 + 検出力 (勝率, is_win) ===\n")
win_results <- list()
for (v in venues) {
  res <- run_two_prop_test(venue_crosstabs[[v]], "is_win")
  win_results[[v]] <- res
  cat(sprintf(
    "%s: 内枠勝率=%.2f%% 外枠勝率=%.2f%% 差=%.2fpt chi2=%.2f p=%.4g power=%.3f\n",
    v, res$p_inner * 100, res$p_outer * 100, res$diff_pt, res$chi2, res$p_value, res$power
  ))
}

# ---- 全体: 二元配置分散分析 (frame_group x venue) ----
cat("\n=== 5. 全体: 行レベルデータ取得 + 二元配置ANOVA (is_place ~ frame_group * venue_name) ===\n")
row_df <- dbGetQuery(con, "SELECT venue_name, frame_group, is_place, is_win FROM horses")
row_df$frame_group <- factor(row_df$frame_group, levels = c("inner", "outer"))
row_df$venue_name <- factor(row_df$venue_name, levels = venues)

aov_model <- aov(is_place ~ frame_group * venue_name, data = row_df)
aov_summary <- summary(aov_model)
print(aov_summary)

aov_tbl <- aov_summary[[1]]
# summary.aov の行名は固定幅で末尾に空白パディングされる。"frame_group" は
# "frame_group:venue_name" とのpmatch(部分一致)が曖昧になりNAを返すため、trimwsしてから厳密一致で引く。
rownames(aov_tbl) <- trimws(rownames(aov_tbl))
interaction_row <- aov_tbl["frame_group:venue_name", ]
frame_row <- aov_tbl["frame_group", ]
venue_row <- aov_tbl["venue_name", ]

# power.anova.test: groups=2(frame_group)x4(venue)=8セル, セルあたり平均n,
# between.var=8セル平均の分散, within.var=残差平均平方(ANOVAの残差MS)をそのまま利用
cell_means <- aggregate(is_place ~ frame_group + venue_name, data = row_df, mean)
cell_ns <- aggregate(is_place ~ frame_group + venue_name, data = row_df, length)
avg_n_per_cell <- mean(cell_ns$is_place)
between_var <- var(cell_means$is_place)
within_var <- aov_tbl["Residuals", "Mean Sq"]

anova_power <- tryCatch(
  power.anova.test(groups = nrow(cell_means), n = avg_n_per_cell,
                    between.var = between_var, within.var = within_var, sig.level = alpha),
  error = function(e) NULL
)

cat("\n--- power.anova.test (全体8セル design, 観測データに基づくpost-hoc検出力) ---\n")
if (!is.null(anova_power)) print(anova_power)

dbDisconnect(con)

# ---- レポート出力 ----
cat("\n=== 6. レポート出力 ===\n")

fmt_row <- function(v, res) {
  sig <- if (res$p_value < alpha) "有意差あり" else "有意差なし"
  sprintf("| %s | %.2f%% | %.2f%% | %+.2fpt | %.2f | %.3g | %s | %.3f |",
          v, res$p_inner * 100, res$p_outer * 100, res$diff_pt, res$chi2, res$p_value, sig, res$power)
}

lines <- c(
  "# 20260922 — 枠番(post position)バイアスの会場別統計的検証",
  "",
  "## 背景・データソース",
  "`data_scientist/20260922_investigation_notes.md` §8 の事前登録に基づく検証。",
  "中央競馬の枠順は抽選で決まり馬の実力と独立に割り当てられるため、",
  "frame_number<=4(内枠)/5-8(外枠)の2群比較は疑似ランダム化比較として扱える。",
  "SQLite(`data/cache/frame_bias_analysis.db`、`build_frame_bias_db.py`で構築)をRSQLite経由でSQL集計し、",
  "検定・分散分析・検出力計算はR(`chisq.test`/`aov`/`power.prop.test`/`power.anova.test`)で実施した。",
  "",
  "## 仮説・有意水準(実行前に明文化)",
  "- H0(会場ごと): 枠番グループ(内枠/外枠)と複勝(勝利)有無は独立である",
  "- H0(全体): 枠番グループの複勝率への効果は会場によらず一定(交互作用なし)",
  "- 有意水準: alpha = 0.05(共通)",
  "",
  "## 対象データ",
  "小倉芝1200m/福島芝1200m/東京芝1400m/中京芝1400m。ばんえい・障害競走・distance平均値混入バグ行は除外済み。",
  "",
  "## 会場別 カイ二乗検定(複勝率, is_place)",
  "",
  "| 会場 | 内枠複勝率 | 外枠複勝率 | 差(pt) | chi2 | p値 | 判定(a=0.05) | 検出力(post-hoc) |",
  "|---|---|---|---|---|---|---|---|"
)
for (v in venues) lines <- c(lines, fmt_row(v, place_results[[v]]))

lines <- c(lines, "", "## 会場別 カイ二乗検定(勝率, is_win)", "",
  "| 会場 | 内枠勝率 | 外枠勝率 | 差(pt) | chi2 | p値 | 判定(a=0.05) | 検出力(post-hoc) |",
  "|---|---|---|---|---|---|---|---|")
for (v in venues) lines <- c(lines, fmt_row(v, win_results[[v]]))

lines <- c(lines, "",
  "## 全体: 二元配置分散分析 (is_place ~ frame_group * venue_name)",
  "```",
  paste(capture.output(print(aov_summary)), collapse = "\n"),
  "```",
  sprintf("- frame_group 主効果: F=%.3f, p=%.3g", frame_row$`F value`, frame_row$`Pr(>F)`),
  sprintf("- venue_name 主効果: F=%.3f, p=%.3g", venue_row$`F value`, venue_row$`Pr(>F)`),
  sprintf("- frame_group:venue_name 交互作用: F=%.3f, p=%.3g", interaction_row$`F value`, interaction_row$`Pr(>F)`),
  "",
  "## power.anova.test(全体8セルdesign、観測データに基づくpost-hoc検出力)",
  "```",
  if (!is.null(anova_power)) paste(capture.output(print(anova_power)), collapse = "\n") else "計算失敗",
  "```",
  "",
  "## 検出力に関する注意",
  "サンプルサイズは既存データ件数という制約で事後的に決まっており、事前に検出力目標からサンプルサイズを設計したものではない。",
  "ここでの`power.prop.test`/`power.anova.test`は観測された効果量・件数に基づく事後(post-hoc)検出力であり、",
  "「今回のデータ量でどの程度の効果まで検出できる設計だったか」を確認する目的で算出している。",
  "",
  "## 判定",
  sprintf("交互作用(frame_group:venue_name)のp値=%.3g は alpha=0.05 と比較して%s。",
          interaction_row$`Pr(>F)`, if (interaction_row$`Pr(>F)` < alpha) "有意" else "非有意"),
  "",
  "## 次のアクション",
  "- 交互作用が有意だった場合: `memos/domain_knowledge.md`へ会場別枠番バイアスの知見として追記し、",
  "  会場×枠番の特徴量化(`frame_number_course_bias`の再挑戦)をTASKS.mdへ追加するか検討する",
  "- 交互作用が非有意だった場合: 4会場のみでは検出力不足の可能性がある旨を明記し、対象会場を広げた再検証を検討する"
)

dir.create(dirname(report_path), showWarnings = FALSE, recursive = TRUE)
writeLines(lines, report_path)
cat(sprintf("\nレポートを書き出しました: %s\n", report_path))

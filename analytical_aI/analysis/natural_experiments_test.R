#!/usr/bin/env Rscript
# 候補B(季節x馬齢)・C(馬体重増減)・E(距離短縮ローテーション)・D(オッズ変動)の統計的検証
#
# 背景:
#   data_scientist/20260922_investigation_notes.md §10 で事前登録した4候補。
#   候補A(枠番バイアス)と異なり、これらは割り当てが非ランダムな自然発生変数であり
#   観察研究(observational)に近い。有意差が出ても「関連」であり「因果」ではない点に注意。
#
# 有意水準: 全てalpha=0.05(共通、実行前に決定)
#
# データ: build_natural_experiments_db.py が作成した
#         data/cache/natural_experiments_analysis.db (candidate_b/c/e/d テーブル)
#
# 実行:
#   Rscript analytical_aI/analysis/natural_experiments_test.R

suppressWarnings(suppressMessages({
  library(DBI)
  library(RSQLite)
}))

script_args <- commandArgs(trailingOnly = FALSE)
script_path <- sub("^--file=", "", script_args[grep("^--file=", script_args)])
project_root <- normalizePath(file.path(dirname(script_path), "..", ".."))
db_path <- file.path(project_root, "data", "cache", "natural_experiments_analysis.db")
report_path <- file.path(project_root, "memos", "reports", "20260922_natural_experiments_bcde.md")

alpha <- 0.05
con <- dbConnect(RSQLite::SQLite(), db_path)

two_prop <- function(tab, sig.level = alpha) {
  # tab: 2x2 matrix, rows=group, cols=c(FALSE outcome, TRUE outcome)
  chi <- chisq.test(tab, correct = TRUE)
  n1 <- sum(tab[1, ]); n2 <- sum(tab[2, ])
  p1 <- tab[1, 2] / n1; p2 <- tab[2, 2] / n2
  pw <- tryCatch(power.prop.test(n = (n1 + n2) / 2, p1 = p1, p2 = p2, sig.level = sig.level),
                 error = function(e) NULL)
  list(chi2 = unname(chi$statistic), p_value = chi$p.value,
       n1 = n1, n2 = n2, p1 = p1, p2 = p2, diff_pt = (p1 - p2) * 100,
       power = if (is.null(pw)) NA else pw$power)
}

report_lines <- c(
  "# 20260922 — 候補B・C・E・Dの統計的検証(観察研究)",
  "",
  "## 背景",
  "`data_scientist/20260922_investigation_notes.md` §10 の事前登録に基づく。",
  "候補A(枠番バイアス、抽選による疑似ランダム化)と異なり、本レポートの4候補はいずれも",
  "**割り当てが非ランダムな自然発生変数**であり、観察研究(observational)に近い。",
  "有意差が出た場合も「関連」であり「因果」の主張はできない。",
  "",
  "有意水準: 全てalpha=0.05(実行前に決定)",
  ""
)

## ============================================================
## 候補B: 季節(is_summer) x 馬齢(is_young)
## ============================================================
cat("=== 候補B: 季節x馬齢 ===\n")
b <- dbGetQuery(con, "SELECT is_young, is_summer, is_win, is_place FROM candidate_b")

run_age_summer <- function(young_flag, outcome_col) {
  sub <- b[b$is_young == young_flag, ]
  tab <- table(sub$is_summer, sub[[outcome_col]])
  tab <- tab[c("0", "1"), c("0", "1")]  # 行=非夏/夏, 列=非該当/該当
  two_prop(tab)
}

b_results <- list(
  young_place = run_age_summer(1, "is_place"), old_place = run_age_summer(0, "is_place"),
  young_win = run_age_summer(1, "is_win"), old_win = run_age_summer(0, "is_win")
)
for (k in names(b_results)) {
  r <- b_results[[k]]
  cat(sprintf("%s: 夏=%.2f%% 非夏=%.2f%% 差=%+.2fpt chi2=%.2f p=%.4g power=%.3f\n",
              k, r$p1 * 100, r$p2 * 100, r$diff_pt, r$chi2, r$p_value, r$power))
}

report_lines <- c(report_lines,
  "## 候補B: 季節(夏季6-9月) x 馬齢(3歳以下/4歳以上)",
  "",
  "H0: 各馬齢群で夏季と非夏季の勝率(複勝率)に差はない",
  "",
  "| 群 | 指標 | 夏季 | 非夏季 | 差(pt) | chi2 | p値 | 判定 | power |",
  "|---|---|---|---|---|---|---|---|---|"
)
b_labels <- list(young_place = c("3歳以下", "複勝率"), old_place = c("4歳以上", "複勝率"),
                 young_win = c("3歳以下", "勝率"), old_win = c("4歳以上", "勝率"))
for (k in names(b_results)) {
  r <- b_results[[k]]; lbl <- b_labels[[k]]
  sig <- if (r$p_value < alpha) "有意差あり" else "有意差なし"
  report_lines <- c(report_lines, sprintf("| %s | %s | %.2f%% | %.2f%% | %+.2fpt | %.2f | %.3g | %s | %.3f |",
                     lbl[1], lbl[2], r$p1 * 100, r$p2 * 100, r$diff_pt, r$chi2, r$p_value, sig, r$power))
}
report_lines <- c(report_lines, "")

## ============================================================
## 候補C: 馬体重増減方向(3群)
## ============================================================
cat("\n=== 候補C: 馬体重増減 ===\n")
c_df <- dbGetQuery(con, "SELECT weight_change_category, is_win, is_place FROM candidate_c")
c_df$weight_change_category <- factor(c_df$weight_change_category, levels = c("decrease", "stable", "increase"))

c_place_tab <- table(c_df$weight_change_category, c_df$is_place)
c_win_tab <- table(c_df$weight_change_category, c_df$is_win)
c_place_chi <- chisq.test(c_place_tab)
c_win_chi <- chisq.test(c_win_tab)

cat("複勝率クロス表:\n"); print(c_place_tab)
cat(sprintf("複勝: chi2=%.2f p=%.4g\n", c_place_chi$statistic, c_place_chi$p.value))
cat("勝率クロス表:\n"); print(c_win_tab)
cat(sprintf("勝利: chi2=%.2f p=%.4g\n", c_win_chi$statistic, c_win_chi$p.value))

c_place_rates <- prop.table(c_place_tab, margin = 1)[, "1"]
c_win_rates <- prop.table(c_win_tab, margin = 1)[, "1"]

# 一元配置ANOVA(is_place ~ weight_change_category)
c_aov <- aov(is_place ~ weight_change_category, data = c_df)
c_aov_summary <- summary(c_aov)
print(c_aov_summary)

report_lines <- c(report_lines,
  "## 候補C: 馬体重増減方向(増加>+4kg / 減少<-4kg / 安定-4~+4kg)",
  "",
  "H0: 3群間で勝率(複勝率)に差はない",
  "",
  "| 群 | n | 勝率 | 複勝率 |",
  "|---|---|---|---|"
)
for (lv in levels(c_df$weight_change_category)) {
  n <- sum(c_df$weight_change_category == lv)
  report_lines <- c(report_lines, sprintf("| %s | %d | %.2f%% | %.2f%% |",
                     lv, n, c_win_rates[lv] * 100, c_place_rates[lv] * 100))
}
c_aov_p <- c_aov_summary[[1]][["Pr(>F)"]][1]
report_lines <- c(report_lines, "",
  sprintf("- カイ二乗検定(複勝率 x 3群): chi2=%.2f, p=%.4g", c_place_chi$statistic, c_place_chi$p.value),
  sprintf("- カイ二乗検定(勝率 x 3群): chi2=%.2f, p=%.4g", c_win_chi$statistic, c_win_chi$p.value),
  sprintf("- 一元配置ANOVA(複勝率 ~ 3群): F=%.3f, p=%.4g", c_aov_summary[[1]][["F value"]][1], c_aov_p),
  sprintf("- 判定(alpha=0.05): %s", if (c_place_chi$p.value < alpha) "有意差あり" else "有意差なし"),
  ""
)

## ============================================================
## 候補E: 距離短縮ローテーション
## ============================================================
cat("\n=== 候補E: 距離短縮ローテーション ===\n")
e_df <- dbGetQuery(con, "SELECT is_shorten, is_win, is_place FROM candidate_e")
e_place_tab <- table(e_df$is_shorten, e_df$is_place)
e_win_tab <- table(e_df$is_shorten, e_df$is_win)
e_place_res <- two_prop(e_place_tab[c("1", "0"), ])  # 行1=短縮, 行2=非短縮
e_win_res <- two_prop(e_win_tab[c("1", "0"), ])
cat(sprintf("複勝率: 短縮=%.2f%% 非短縮=%.2f%% 差=%+.2fpt chi2=%.2f p=%.4g power=%.3f\n",
            e_place_res$p1 * 100, e_place_res$p2 * 100, e_place_res$diff_pt,
            e_place_res$chi2, e_place_res$p_value, e_place_res$power))
cat(sprintf("勝率: 短縮=%.2f%% 非短縮=%.2f%% 差=%+.2fpt chi2=%.2f p=%.4g power=%.3f\n",
            e_win_res$p1 * 100, e_win_res$p2 * 100, e_win_res$diff_pt,
            e_win_res$chi2, e_win_res$p_value, e_win_res$power))

report_lines <- c(report_lines,
  "## 候補E: 距離短縮ローテーション(前走より距離が短い vs それ以外)",
  "",
  "H0: 距離短縮群とそれ以外で勝率(複勝率)に差はない",
  "",
  "| 指標 | 短縮群 | 非短縮群 | 差(pt) | chi2 | p値 | 判定 | power |",
  "|---|---|---|---|---|---|---|---|",
  sprintf("| 複勝率 | %.2f%% | %.2f%% | %+.2fpt | %.2f | %.3g | %s | %.3f |",
          e_place_res$p1 * 100, e_place_res$p2 * 100, e_place_res$diff_pt, e_place_res$chi2,
          e_place_res$p_value, if (e_place_res$p_value < alpha) "有意差あり" else "有意差なし", e_place_res$power),
  sprintf("| 勝率 | %.2f%% | %.2f%% | %+.2fpt | %.2f | %.3g | %s | %.3f |",
          e_win_res$p1 * 100, e_win_res$p2 * 100, e_win_res$diff_pt, e_win_res$chi2,
          e_win_res$p_value, if (e_win_res$p_value < alpha) "有意差あり" else "有意差なし", e_win_res$power),
  ""
)

## ============================================================
## 候補D: オッズ変動(早期→確定)
## ============================================================
cat("\n=== 候補D: オッズ変動 ===\n")
d_df <- dbGetQuery(con, "SELECT final_odds, shrink_ratio, is_win, is_place FROM candidate_d")
cat(sprintf("サンプル数: %d\n", nrow(d_df)))
d_df$dropped <- ifelse(d_df$shrink_ratio <= 0.9, 1, 0)  # 10%以上短縮=資金が集まった
d_place_tab <- table(d_df$dropped, d_df$is_place)
d_win_tab <- table(d_df$dropped, d_df$is_win)
d_place_res <- two_prop(d_place_tab[c("1", "0"), ])
d_win_res <- two_prop(d_win_tab[c("1", "0"), ])
cat(sprintf("複勝率: 短縮群=%.2f%% 非短縮群=%.2f%% 差=%+.2fpt chi2=%.2f p=%.4g power=%.3f\n",
            d_place_res$p1 * 100, d_place_res$p2 * 100, d_place_res$diff_pt,
            d_place_res$chi2, d_place_res$p_value, d_place_res$power))
cat(sprintf("勝率: 短縮群=%.2f%% 非短縮群=%.2f%% 差=%+.2fpt chi2=%.2f p=%.4g power=%.3f\n",
            d_win_res$p1 * 100, d_win_res$p2 * 100, d_win_res$diff_pt,
            d_win_res$chi2, d_win_res$p_value, d_win_res$power))
cat(sprintf("参考: 短縮群の平均最終オッズ=%.1f, 非短縮群の平均最終オッズ=%.1f (交絡確認用)\n",
            mean(d_df$final_odds[d_df$dropped == 1]), mean(d_df$final_odds[d_df$dropped == 0])))

report_lines <- c(report_lines,
  "## 候補D: オッズ変動(早期オッズ→確定オッズの短縮率、shrink_ratio<=0.9で「短縮群」)",
  "",
  sprintf("サンプル数: %d頭(keibaoddsデータがracedataと一致した547レースのみ)", nrow(d_df)),
  "",
  "H0: オッズ短縮群と非短縮群で勝率(複勝率)に差はない",
  "",
  "| 指標 | 短縮群 | 非短縮群 | 差(pt) | chi2 | p値 | 判定 | power |",
  "|---|---|---|---|---|---|---|---|",
  sprintf("| 複勝率 | %.2f%% | %.2f%% | %+.2fpt | %.2f | %.3g | %s | %.3f |",
          d_place_res$p1 * 100, d_place_res$p2 * 100, d_place_res$diff_pt, d_place_res$chi2,
          d_place_res$p_value, if (d_place_res$p_value < alpha) "有意差あり" else "有意差なし", d_place_res$power),
  sprintf("| 勝率 | %.2f%% | %.2f%% | %+.2fpt | %.2f | %.3g | %s | %.3f |",
          d_win_res$p1 * 100, d_win_res$p2 * 100, d_win_res$diff_pt, d_win_res$chi2,
          d_win_res$p_value, if (d_win_res$p_value < alpha) "有意差あり" else "有意差なし", d_win_res$power),
  "",
  sprintf("参考(交絡確認): 短縮群の平均最終オッズ=%.1f / 非短縮群の平均最終オッズ=%.1f",
          mean(d_df$final_odds[d_df$dropped == 1]), mean(d_df$final_odds[d_df$dropped == 0])),
  ""
)

dbDisconnect(con)

## ============================================================
## レポート出力
## ============================================================
report_lines <- c(report_lines,
  "## 総合考察",
  "本レポートの4候補は候補A(枠番=抽選による疑似ランダム化)と異なり、いずれも観察研究であり",
  "交絡因子を統制できていない。有意差が確認された項目も「相関」であり「因果」を主張できる設計ではない。",
  "各候補の個別考察は`data_scientist/20260922_investigation_notes.md` §10に別途記載する。"
)

dir.create(dirname(report_path), showWarnings = FALSE, recursive = TRUE)
writeLines(report_lines, report_path)
cat(sprintf("\nレポートを書き出しました: %s\n", report_path))

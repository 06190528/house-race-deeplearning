@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/c1_style_s100 --objective resid --seeds 5 --seed-base 100 --workers 4 --include running_style_score > logs\c1_style_s100.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra framecourse --cols fc_place fc_place_rel --out runs/c2_framecourse_s100 --seeds 5 --seed-base 100 --workers 4 > logs\c2_framecourse_s100.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/c3_wtrend_s100 --objective resid --seeds 5 --seed-base 100 --workers 4 --include horse_weight_trend_3m horse_weight_trend_weighted > logs\c3_wtrend_s100.out 2>&1
echo CAND_DONE > logs\cand.done

@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra yahoo_jra --cols ys_n ys_s ys_d ys_o ys_pos ys_rel --out runs/yj_style_s100 --seeds 5 --seed-base 100 --workers 4 > logs\yj_style_s100.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra yahoo_jra --cols yp_sum yp_hon yp_n yp_rel --out runs/yj_pro_s100 --seeds 5 --seed-base 100 --workers 4 > logs\yj_pro_s100.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b28_s100 --cand runs/yj_style_s100 > logs\yj_style_cmp.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b28_s100 --cand runs/yj_pro_s100 > logs\yj_pro_cmp.out 2>&1
echo DONE > logs\yj1.done

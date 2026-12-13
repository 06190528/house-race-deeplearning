@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
%RUN% analytical_aI.analysis.eval_nar_extra --extra L --cols l_gap1 l_gap3 l_gap_max5 l_pos3 l_t3f_rate5 --with-b1 --out runs/nar_L_s100 --workers 4 > logs\nar_L_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra K --cols k_last k_mean3 k_best5 k_ewm k_rel --with-b1 --out runs/nar_K_s100 --workers 4 > logs\nar_K_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra W --cols w_wc_delta w_wc_dev w_hw_dev w_hw_best --with-b1 --out runs/nar_W_s100 --workers 4 > logs\nar_W_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra H --cols h_f1_delta h_f1_n h_f2_delta h_f3_mean --with-b1 --out runs/nar_H_s100 --workers 4 > logs\nar_H_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra G --cols g_sd5 g_big_rate g_prev_big g_rebound --with-b1 --out runs/nar_G_s100 --workers 4 > logs\nar_G_s100.out 2>&1
findstr /C:"\"accept\": true" runs\nar_L_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra L --cols l_gap1 l_gap3 l_gap_max5 l_pos3 l_t3f_rate5 --with-b1 --seed-base 200 --out runs/nar_L_s200 --workers 4 > logs\nar_L_s200.out 2>&1
findstr /C:"\"accept\": true" runs\nar_K_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra K --cols k_last k_mean3 k_best5 k_ewm k_rel --with-b1 --seed-base 200 --out runs/nar_K_s200 --workers 4 > logs\nar_K_s200.out 2>&1
findstr /C:"\"accept\": true" runs\nar_W_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra W --cols w_wc_delta w_wc_dev w_hw_dev w_hw_best --with-b1 --seed-base 200 --out runs/nar_W_s200 --workers 4 > logs\nar_W_s200.out 2>&1
findstr /C:"\"accept\": true" runs\nar_H_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra H --cols h_f1_delta h_f1_n h_f2_delta h_f3_mean --with-b1 --seed-base 200 --out runs/nar_H_s200 --workers 4 > logs\nar_H_s200.out 2>&1
findstr /C:"\"accept\": true" runs\nar_G_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra G --cols g_sd5 g_big_rate g_prev_big g_rebound --with-b1 --seed-base 200 --out runs/nar_G_s200 --workers 4 > logs\nar_G_s200.out 2>&1
echo DONE > logs\lkwhg1.done

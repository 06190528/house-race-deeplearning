@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
%RUN% analytical_aI.analysis.eval_nar_extra --extra J --cols j2_jockey j2_trainer j2_owner j2_jt j2_jt_n j2_jockey90 --with-b1 --out runs/nar_J_s100 --workers 4 > logs\nar_J_s100.out 2>&1
findstr /C:"\"accept\": true" runs\nar_J_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra J --cols j2_jockey j2_trainer j2_owner j2_jt j2_jt_n j2_jockey90 --with-b1 --seed-base 200 --out runs/nar_J_s200 --workers 4 > logs\nar_J_s200.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra T2 --cols t2_chg t2_n_cur t2_days_cur t2_gain t2_first --with-b1 --out runs/nar_T2_s100 --workers 4 > logs\nar_T2_s100.out 2>&1
findstr /C:"\"accept\": true" runs\nar_T2_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra T2 --cols t2_chg t2_n_cur t2_days_cur t2_gain t2_first --with-b1 --seed-base 200 --out runs/nar_T2_s200 --workers 4 > logs\nar_T2_s200.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra F --cols f_e f_e_rel f_nfront f_ahead f_lone f_front_share --with-b1 --out runs/nar_F_s100 --workers 4 > logs\nar_F_s100.out 2>&1
findstr /C:"\"accept\": true" runs\nar_F_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra F --cols f_e f_e_rel f_nfront f_ahead f_lone f_front_share --with-b1 --seed-base 200 --out runs/nar_F_s200 --workers 4 > logs\nar_F_s200.out 2>&1
echo DONE > logs\jtf.done

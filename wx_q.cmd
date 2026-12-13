@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
%RUN% analytical_aI.analysis.eval_nar_extra --extra Q --cols q_chg q_dev5 q_up_win q_down_rate5 --with-b1 --out runs/nar_Q_s100 --workers 4 > logs\nar_Q_s100.out 2>&1
findstr /C:"\"accept\": true" runs\nar_Q_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra Q --cols q_chg q_dev5 q_up_win q_down_rate5 --with-b1 --seed-base 200 --out runs/nar_Q_s200 --workers 4 > logs\nar_Q_s200.out 2>&1
echo DONE > logs\q1.done

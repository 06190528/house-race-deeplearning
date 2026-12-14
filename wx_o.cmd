@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
%RUN% analytical_aI.analysis.eval_nar_extra --extra O --cols o_d30 o_d30_rel o_d10 o_d10_rel o_d5 o_d5_rel --with-b1 --out runs/nar_O_s100 --workers 4 > logs\nar_O_s100.out 2>&1
findstr /C:"\"accept\": true" runs\nar_O_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra O --cols o_d30 o_d30_rel o_d10 o_d10_rel o_d5 o_d5_rel --with-b1 --seed-base 200 --out runs/nar_O_s200 --workers 4 > logs\nar_O_s200.out 2>&1
echo DONE > logs\o1.done

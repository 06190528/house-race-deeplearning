@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
set JC=jk_eff tr_eff ow_eff sire_eff jk_eff_rel tr_eff_rel
%RUN% analytical_aI.analysis.eval_nar_extra --extra effect --cols %JC% --with-b1 --out runs/nar_ef_s100 --workers 4 > logs\nar_ef_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra effect --cols %JC% --with-b1 --seed-base 200 --out runs/nar_ef_s200 --workers 4 > logs\nar_ef_s200.out 2>&1
%RUN% analytical_aI.analysis.eval_v2_extra run --extra effect --cols %JC% --out runs/ef_s100 --seeds 5 --seed-base 100 --workers 4 > logs\ef_s100.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b35_s100 --cand runs/ef_s100 > logs\ef_cmp.out 2>&1
echo DONE > logs\effect1.done

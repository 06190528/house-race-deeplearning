# 週末レースの評価スナップショット(木22:00・土8:00・日8:00・月12:00)をWindowsのタスクスケジューラに登録する
$base = "C:\Users\meisn\mac-storage\house-race-deeplearning\functions\scrape"
$py = (Get-Command python -ErrorAction Stop).Source
$action = New-ScheduledTaskAction -Execute $py -Argument "snapshot_oikiri_eval_live.py" -WorkingDirectory $base
$trigs = @(
  (New-ScheduledTaskTrigger -Weekly -DaysOfWeek Thursday -At 22:00),
  (New-ScheduledTaskTrigger -Weekly -DaysOfWeek Saturday -At 08:00),
  (New-ScheduledTaskTrigger -Weekly -DaysOfWeek Sunday -At 08:00),
  (New-ScheduledTaskTrigger -Weekly -DaysOfWeek Monday -At 12:00)
)
$set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName "house-race-oikieval-live" -Action $action -Trigger $trigs -Settings $set -Force | Out-Null
"registered"

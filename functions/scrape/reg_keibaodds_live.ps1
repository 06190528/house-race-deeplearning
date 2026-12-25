# keibaodds の全券種の時系列を発走前に保存する常駐を登録して起動する(Windows で1回実行)
$base = "C:\Users\meisn\mac-storage\house-race-deeplearning\functions\scrape"
$pyw = (Get-Command pythonw -ErrorAction Stop).Source
$action = New-ScheduledTaskAction -Execute $pyw -Argument "-X utf8 capture_keibaodds_nar.py" -WorkingDirectory $base
$trig = New-ScheduledTaskTrigger -AtLogOn
$set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 5) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName "house-race-keibaodds-live" -Action $action -Trigger $trig -Settings $set -Force | Out-Null
Start-ScheduledTask -TaskName "house-race-keibaodds-live"
Start-Sleep 3; (Get-ScheduledTask "house-race-keibaodds-live").State

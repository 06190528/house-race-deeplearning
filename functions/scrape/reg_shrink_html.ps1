# 保存済み HTML の掃除と圧縮(shrink_html.py)を毎日4時に動かすタスクを登録し、今すぐ1回起動する(Windows で1回実行)
$base = "C:\Users\meisn\mac-storage\house-race-deeplearning\functions\scrape"
$pyw = (Get-Command pythonw -ErrorAction Stop).Source
$action = New-ScheduledTaskAction -Execute $pyw -Argument "-X utf8 shrink_html.py" -WorkingDirectory $base
$trig = New-ScheduledTaskTrigger -Daily -At 4am
$set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew -StartWhenAvailable
Register-ScheduledTask -TaskName "house-race-shrink-html" -Action $action -Trigger $trig -Settings $set -Force | Out-Null
Start-ScheduledTask -TaskName "house-race-shrink-html"
Start-Sleep 3; (Get-ScheduledTask "house-race-shrink-html").State

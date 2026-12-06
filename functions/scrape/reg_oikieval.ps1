$base = "C:\Users\meisn\mac-storage\house-race-deeplearning\functions\scrape"
$pyw = (Get-Command pythonw -ErrorAction Stop).Source
$arg = "crawl_loop.py --name oikieval --data oikiriEvalRawHtmlData -- fetch_oikiri_eval_netkeiba.py --ids-file eval_ids.txt --floor 2.0"
$action = New-ScheduledTaskAction -Execute $pyw -Argument $arg -WorkingDirectory $base
$trig = New-ScheduledTaskTrigger -AtLogOn
$set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 5) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName "house-race-oikieval" -Action $action -Trigger $trig -Settings $set -Force | Out-Null
Start-ScheduledTask -TaskName "house-race-oikieval"
"started"

$base = "C:\Users\meisn\mac-storage\house-race-deeplearning\functions\scrape"
$pyw = (Get-Command pythonw -ErrorAction Stop).Source
$jobs = @(
  @{n="yahoo";     d="yahooKeibaRawHtmlData"; a="crawl_yahoo_keiba.py --workers 2 --interval 1.5 --min-interval 0.6 --stage-interval 0.8"},
  @{n="keibabook"; d="keibabookRawHtmlData";  a="crawl_keibabook.py --workers 2 --delay 3 --min-delay 0.6"}
)
foreach ($t in $jobs) {
  $arg = "crawl_loop.py --name $($t.n) --data $($t.d) -- $($t.a)"
  $action = New-ScheduledTaskAction -Execute $pyw -Argument $arg -WorkingDirectory $base
  $trig = New-ScheduledTaskTrigger -AtLogOn
  $set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 5) -MultipleInstances IgnoreNew
  Register-ScheduledTask -TaskName "house-race-$($t.n)" -Action $action -Trigger $trig -Settings $set -Force | Out-Null
  Start-ScheduledTask -TaskName "house-race-$($t.n)"
  "started house-race-$($t.n)"
}

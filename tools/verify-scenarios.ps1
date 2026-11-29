# verify-scenarios.ps1 — post-fix functional verification of all business flows
# S1 happy path | S2 fraud rules | S3 velocity -> card block | S6 NEW blocked-card enforcement | audit
$api = "http://localhost:8001/api/payments"
$script:pass = 0; $script:fail = 0

function Check($name, $ok, $detail) {
  if ($ok) { $script:pass++ } else { $script:fail++ }
  $tag = if ($ok) { "PASS" } else { "FAIL!" }
  Write-Host ("[{0}] {1,-44} {2}" -f $tag, $name, $detail)
}
function Post($json) {
  try { return Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body $json -TimeoutSec 20 }
  catch { return $null }
}

Write-Host "== health (all 5) ==" -ForegroundColor Cyan
foreach ($p in 8001..8005) {
  try {
    $h = Invoke-RestMethod -Uri "http://localhost:$p/health" -TimeoutSec 10
    Check "health $p" ($h.status -ne 'DOWN') "$($h.status) consumer=$($h.consumer) db=$($h.db)"
  } catch { Check "health $p" $false "unreachable" }
}

Write-Host "`n== S1 happy path: card-001, 15 000 KZT ==" -ForegroundColor Cyan
$r = Post '{"cardId":"card-001","merchant":"Magnum Almaty","amount":15000}'
Start-Sleep -Seconds 7
$payments = Invoke-RestMethod -Uri "http://localhost:8001/api/payments" -TimeoutSec 15
$p1 = $payments | Where-Object { $_.id -eq $r.paymentId }
Check "S1 payment COMPLETED" ($p1.status -eq 'COMPLETED') "status=$($p1.status)"
$notif = Invoke-RestMethod -Uri "http://localhost:8004/api/notifications" -TimeoutSec 15
$push = $notif | Where-Object { $_.card_id -eq 'card-001' -and $_.channel -eq 'PUSH' }
Check "S1 PUSH notification" ($null -ne $push) "title: $($push.title)"

Write-Host "`n== S2 fraud rules ==" -ForegroundColor Cyan
$r2 = Post '{"cardId":"card-002","merchant":"Technodom","amount":750000}'
Start-Sleep -Seconds 7
$payments = Invoke-RestMethod -Uri "http://localhost:8001/api/payments" -TimeoutSec 15
$p2 = $payments | Where-Object { $_.id -eq $r2.paymentId }
Check "S2 amount_limit decline" ($p2.status -eq 'DECLINED' -and $p2.decline_reason -eq 'amount_limit') "$($p2.status) / $($p2.decline_reason)"

$r3 = Post '{"cardId":"card-002","merchant":"AliExpress","amount":250000,"country":"CN"}'
Start-Sleep -Seconds 7
$payments = Invoke-RestMethod -Uri "http://localhost:8001/api/payments" -TimeoutSec 15
$p3 = $payments | Where-Object { $_.id -eq $r3.paymentId }
Check "S2 foreign_large_payment decline" ($p3.status -eq 'DECLINED' -and $p3.decline_reason -eq 'foreign_large_payment') "$($p3.status) / $($p3.decline_reason)"

Write-Host "`n== S3 velocity -> block card-003 ==" -ForegroundColor Cyan
$ids = @()
1..4 | ForEach-Object { $ids += (Post '{"cardId":"card-003","merchant":"Online Store","amount":12000}').paymentId }
Start-Sleep -Seconds 9
$payments = Invoke-RestMethod -Uri "http://localhost:8001/api/payments" -TimeoutSec 15
$st = @()
foreach ($id in $ids) { $st += ($payments | Where-Object { $_.id -eq $id }).status }
$declined = @($st | Where-Object { $_ -eq 'DECLINED' }).Count
$completed = @($st | Where-Object { $_ -eq 'COMPLETED' }).Count
Check "S3 velocity: 2 approved, 2 declined" ($completed -eq 2 -and $declined -eq 2) "completed=$completed declined=$declined"
$cards = Invoke-RestMethod -Uri "http://localhost:8003/api/cards" -TimeoutSec 15
$c3 = $cards | Where-Object { $_.card_id -eq 'card-003' }
Check "S3 card-003 BLOCKED in card-service" ($c3.status -eq 'BLOCKED') "status=$($c3.status) reason=$($c3.blocked_reason)"
$notif = Invoke-RestMethod -Uri "http://localhost:8004/api/notifications" -TimeoutSec 15
$sms = $notif | Where-Object { $_.card_id -eq 'card-003' -and $_.title -eq 'Card blocked' }
Check "S3 block SMS" ($null -ne $sms) "SMS body: $($sms.body)"

Write-Host "`n== S6 NEW: blocked card rejected at the door (B6) ==" -ForegroundColor Cyan
try {
  $r6 = Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body '{"cardId":"card-003","merchant":"Another Store","amount":100}' -TimeoutSec 15
  Check "S6 blocked card rejected (422)" $false "unexpected 202: $($r6.paymentId)"
} catch {
  $sc = [int]$_.Exception.Response.StatusCode
  $body = $_.ErrorDetails.Message
  Check "S6 blocked card rejected (422)" ($sc -eq 422) "HTTP $sc $body"
}

Write-Host "`n== audit stats ==" -ForegroundColor Cyan
$stats = Invoke-RestMethod -Uri "http://localhost:8005/api/stats" -TimeoutSec 15
Check "audit cardsBlocked = 1" ($stats.cardsBlocked -eq 1) "cardsBlocked=$($stats.cardsBlocked)"
Check "audit decline stats sane" ($stats.totalEvents -ge 7) "total=$($stats.totalEvents) A=$($stats.fraudVerdicts.approved) D=$($stats.fraudVerdicts.declined) rate=$($stats.fraudVerdicts.declineRate)%"

Write-Host "`nRESULT: $pass passed, $fail failed" -ForegroundColor Yellow

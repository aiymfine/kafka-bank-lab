# retest-clean.ps1 — properly-escaped payloads for the probes that got mangled
$api = "http://localhost:8001/api/payments"

Write-Output "=== 1. SQLi in cardId (proper JSON) ==="
$sqli = '{"cardId":"card-001''; DROP TABLE payments;--","merchant":"sqli-probe","amount":100}'
try {
  $r = Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body $sqli -TimeoutSec 20
  Write-Output "HTTP 202 accepted: $($r.paymentId)"
} catch { Write-Output "HTTP $([int]$_.Exception.Response.StatusCode): $($_.ErrorDetails.Message)" }

Write-Output "=== 2. string amount ==="
$str = '{"cardId":"card-001","merchant":"string-amount-probe","amount":"12345"}'
try {
  $r = Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body $str -TimeoutSec 20
  Write-Output "HTTP 202 accepted (type-lax): $($r.paymentId)"
} catch { Write-Output "HTTP $([int]$_.Exception.Response.StatusCode)" }

Write-Output "=== 3. array amount ==="
$arr = '{"cardId":"card-001","merchant":"array-amount-probe","amount":[100]}'
try {
  $r = Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body $arr -TimeoutSec 20
  Write-Output "HTTP 202 accepted (type-lax): $($r.paymentId)"
} catch { Write-Output "HTTP $([int]$_.Exception.Response.StatusCode)" }

Start-Sleep -Seconds 6
Write-Output "=== 4. post-retest integrity ==="
$payments = Invoke-RestMethod -Uri "http://localhost:8001/api/payments" -TimeoutSec 15
Write-Output "payments rows: $($payments.Count) (SQLi DROP neutralized if table still has rows)"
$latest = $payments | Where-Object { $_.merchant -like '*probe*' } | Select-Object -First 3
$latest | ForEach-Object { Write-Output ("  {0}  {1}  {2}  amount={3}" -f $_.id.Substring(0,8), $_.card_id, $_.status, $_.amount) }

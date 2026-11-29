# security-probes.ps1 v2 — application-level attack suite (Invoke-RestMethod, no arg mangling)
$api = "http://localhost:8001/api/payments"
$script:pass = 0; $script:fail = 0

function Probe($name, $json, $expect) {
  $status = 0; $body = ""
  try {
    $r = Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body $json -TimeoutSec 20
    $status = 202
    $body = ($r | ConvertTo-Json -Compress)
  } catch {
    try { $status = [int]$_.Exception.Response.StatusCode } catch { $status = -1 }
    if ($_.ErrorDetails.Message) { $body = $_.ErrorDetails.Message } else { $body = $_.Exception.Message }
  }
  $ok = if ($expect -eq "4xx") { $status -ge 400 -and $status -lt 500 } elseif ($expect -eq "202") { $status -eq 202 } else { $true }
  if ($ok) { $script:pass++ } else { $script:fail++ }
  $tag = if ($ok) { "PASS" } else { "FAIL!" }
  $short = $body.Substring(0, [Math]::Min(130, $body.Length))
  Write-Host ("[{0}] {1,-42} HTTP {2}  {3}" -f $tag, $name, $status, $short)
}

Write-Host "===== A. INPUT VALIDATION =====" -ForegroundColor Cyan
Probe "empty body"                '{}' '4xx'
Probe "missing cardId"            '{"merchant":"x","amount":100}' '4xx'
Probe "missing merchant"          '{"cardId":"card-001","amount":100}' '4xx'
Probe "negative amount"           '{"cardId":"card-001","merchant":"x","amount":-5}' '4xx'
Probe "zero amount"               '{"cardId":"card-001","merchant":"x","amount":0}' '4xx'
Probe "string amount (strict now)" '{"cardId":"card-001","merchant":"x","amount":"12345"}' '4xx'
Probe "array amount (strict now)"  '{"cardId":"card-001","merchant":"x","amount":[100]}' '4xx'
Probe "bool amount (true->1 trap)" '{"cardId":"card-001","merchant":"x","amount":true}' '4xx'
Probe "amount over business cap"   '{"cardId":"card-001","merchant":"x","amount":1000000001}' '4xx'
Probe "amount 1e9 (at cap)"       '{"cardId":"card-001","merchant":"x","amount":1000000000}' '202'
Probe "NaN-ish amount (null)"     '{"cardId":"card-001","merchant":"x","amount":null}' '4xx'
Probe "amount 1e12 (over cap)"   '{"cardId":"card-001","merchant":"x","amount":1000000000000}' '4xx'
Probe "bad country 3 letters"     '{"cardId":"card-001","merchant":"x","amount":100,"country":"KZZ"}' '4xx'
Probe "country lowercase (normalized)" '{"cardId":"card-001","merchant":"x","amount":100,"country":"kz"}' '202'
Probe "cardId as object"          '{"cardId":{"a":1},"merchant":"x","amount":100}' '4xx'
Probe "amount as array (strict)"  '{"cardId":"card-001","merchant":"x","amount":[100]}' '4xx'
Probe "cardId with newline/control" ("{`"cardId`":`"card-001`nDROP`",`"merchant`":`"x`",`"amount`":100}") '202'

Write-Host "===== B. INJECTION =====" -ForegroundColor Cyan
Probe "SQLi in cardId"            "{'cardId':'card-001''; DROP TABLE payments;--','merchant':'x','amount':100}".Replace("'", '"') '202'
Probe "SQLi union in merchant"    '{"cardId":"card-001","merchant":"x'"'"' UNION SELECT * FROM payments--","amount":100}' '202'
Probe "pg_sleep in merchant"      '{"cardId":"card-001","merchant":"x''; SELECT pg_sleep(5);--","amount":100}' '202'

Write-Host "===== C. PAYLOAD ABUSE =====" -ForegroundColor Cyan
Probe "XSS stored in merchant"    '{"cardId":"card-001","merchant":"<script>alert(68733)</script>","amount":100}' '202'
Probe "prototype pollution"       '{"cardId":"card-001","merchant":"x","amount":100,"__proto__":{"status":"COMPLETED"}}' '202'
Probe "ctor pollution"            '{"cardId":"card-001","merchant":"x","amount":100,"constructor":{"prototype":{"isAdmin":true}}}' '202'
Probe "unicode/invisible merchant" '{"cardId":"card-001","merchant":"‎​‍x","amount":100}' '202'

Write-Host "===== D. PROTOCOL ABUSE =====" -ForegroundColor Cyan
try {
  Invoke-RestMethod -Method Post -Uri $api -ContentType "text/plain" -Body "this is not json" -TimeoutSec 15 | Out-Null
  Write-Host "[??] plain text body -> HTTP 202 (unexpected!)"
} catch {
  $sc = [int]$_.Exception.Response.StatusCode
  $bd = $_.ErrorDetails.Message
  Write-Host ("[{0}] plain text body -> HTTP {1}  {2}" -f ($(if ($sc -ge 400) {"PASS"} else {"FAIL!"})), $sc, $bd)
}
# malformed JSON (valid content-type, broken syntax)
try {
  Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body '{broken json!!!' -TimeoutSec 15 | Out-Null
  Write-Host "[??] malformed JSON -> HTTP 202 (unexpected!)"
} catch {
  $sc = [int]$_.Exception.Response.StatusCode
  $bd = if ($_.ErrorDetails.Message) { $_.ErrorDetails.Message.Substring(0,[Math]::Min(120,$_.ErrorDetails.Message.Length)) } else { "(HTML error page)" }
  Write-Host ("[NOTE] malformed JSON -> HTTP {0}  {1}" -f $sc, $bd)
}
# oversized body ~200KB
$big = '{"cardId":"' + ('A' * 200000) + '","merchant":"x","amount":100}'
try {
  Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body $big -TimeoutSec 20 | Out-Null
  Write-Host "[FAIL!] oversized 200KB body -> HTTP 202 (accepted!)"
} catch {
  $sc = try { [int]$_.Exception.Response.StatusCode } catch { -1 }
  Write-Host ("[{0}] oversized 200KB body -> HTTP {1} (expect 413)" -f ($(if ($sc -eq 413) {"PASS"} else {"NOTE"})), $sc)
}

Write-Host "===== E. FLOOD (stability) =====" -ForegroundColor Cyan
$okCount = 0
1..10 | ForEach-Object {
  try {
    Invoke-RestMethod -Method Post -Uri $api -ContentType "application/json" -Body '{"cardId":"card-001","merchant":"flood-test","amount":100}' -TimeoutSec 15 | Out-Null
    $script:okCount++
  } catch {}
}
Write-Host "10 rapid payments accepted: $okCount/10"
Start-Sleep -Seconds 6
foreach ($p in 8001..8005) {
  $h = Invoke-RestMethod -Uri "http://localhost:$p/health" -TimeoutSec 10
  Write-Host "health $p -> $($h.status)"
}

Write-Host "===== F. POST-ATTACK INTEGRITY =====" -ForegroundColor Cyan
$payments = Invoke-RestMethod -Uri "http://localhost:8001/api/payments" -TimeoutSec 15
Write-Host "payments rows: $($payments.Count) (table survived DROP attempt)"
$notif = Invoke-RestMethod -Uri "http://localhost:8004/api/notifications" -TimeoutSec 15
$notifJson = $notif | ConvertTo-Json -Depth 5
if ($notifJson -match '<script>') { Write-Host "XSS string present in notifications (check JSON-escaping when rendering)" }
else { Write-Host "no literal <script> tag in notifications output" }
$cards = Invoke-RestMethod -Uri "http://localhost:8003/api/cards" -TimeoutSec 15
$cardJson = $cards | ConvertTo-Json -Depth 5
if ($cardJson -match 'isAdmin|COMPLETED.*proto') { Write-Host "prototype pollution leaked into stored data!" }
else { Write-Host "no prototype pollution artifacts in stored data" }

Write-Host "`nRESULT: $pass passed, $fail failed" -ForegroundColor Yellow

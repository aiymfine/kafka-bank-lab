# demo/run-demo.ps1 — Kafka Bank Platform demo scenarios (run from Windows)
# Requires: stack up (START_LAB.bat) and the wsrelay bridge running.
# Usage: powershell -File demo\run-demo.ps1 [scenario]

param([string]$Scenario = "all")

$base = "http://localhost"
function Json($obj) { $obj | ConvertTo-Json -Compress }

function Show($title) { Write-Host "`n==================== $title ====================" -ForegroundColor Cyan }
function Get($path) {
    try { (Invoke-RestMethod -Uri "$base$path" -TimeoutSec 15) | ConvertTo-Json -Depth 5 }
    catch { Write-Host "GET $path failed: $($_.Exception.Message)" -ForegroundColor Red }
}

function Scenario1 {
    Show "SCENARIO 1: happy path (approved payment)"
    $body = Json @{ cardId = "card-001"; merchant = "Magnum Almaty"; amount = 15000 }
    Write-Host "POST /api/payments  card-001  15000 KZT  Magnum Almaty"
    Invoke-RestMethod -Method Post -Uri "$base`:8001/api/payments" -ContentType "application/json" -Body $body -TimeoutSec 20 | ConvertTo-Json -Compress
    Start-Sleep -Seconds 6
    Write-Host "-- payments:"
    Get ":8001/api/payments"
    Write-Host "-- notifications:"
    Get ":8004/api/notifications"
}

function Scenario2 {
    Show "SCENARIO 2: fraud rules (amount limit + foreign country)"
    $body1 = Json @{ cardId = "card-001"; merchant = "Technodom"; amount = 750000 }
    Write-Host "POST card-001 750000 KZT (rule: single payment > 500000)"
    Invoke-RestMethod -Method Post -Uri "$base`:8001/api/payments" -ContentType "application/json" -Body $body1 -TimeoutSec 20 | ConvertTo-Json -Compress
    $body2 = Json @{ cardId = "card-002"; merchant = "AliExpress"; amount = 250000; country = "CN" }
    Write-Host "POST card-002 250000 KZT from CN (rule: foreign > 100000)"
    Invoke-RestMethod -Method Post -Uri "$base`:8001/api/payments" -ContentType "application/json" -Body $body2 -TimeoutSec 20 | ConvertTo-Json -Compress
    Start-Sleep -Seconds 6
    Write-Host "-- fraud checks:"
    Get ":8002/api/checks"
    Write-Host "-- notifications (decline SMS):"
    Get ":8004/api/notifications"
}

function Scenario3 {
    Show "SCENARIO 3: velocity burst -> 4th declined -> card BLOCKED"
    1..4 | ForEach-Object {
        $body = Json @{ cardId = "card-003"; merchant = "Online Store $_"; amount = 1000 }
        Write-Host "POST burst $_/4 (card-003, 1000 KZT)"
        Invoke-RestMethod -Method Post -Uri "$base`:8001/api/payments" -ContentType "application/json" -Body $body -TimeoutSec 20 | ConvertTo-Json -Compress
        Start-Sleep -Seconds 2
    }
    Start-Sleep -Seconds 8
    Write-Host "-- fraud checks (velocity decline):"
    Get ":8002/api/checks"
    Write-Host "-- cards (card-003 BLOCKED):"
    Get ":8003/api/cards"
    Write-Host "-- notifications (block SMS):"
    Get ":8004/api/notifications"
    Write-Host "-- audit stats:"
    Get ":8005/api/stats"
}

switch ($Scenario) {
    "1" { Scenario1 }
    "2" { Scenario2 }
    "3" { Scenario3 }
    "all" { Scenario1; Scenario2; Scenario3 }
    default { Write-Host "Unknown scenario. Use 1, 2, 3, or all." }
}

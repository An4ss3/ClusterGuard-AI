# ClusterGuard AI - Phase 1 smoke test (monitoring pipeline).
# Usage (repo root, stack running, .venv created as in README):
#   powershell -ExecutionPolicy Bypass -File scripts\smoke_phase1.ps1                 # ~3 min
#   powershell -ExecutionPolicy Bypass -File scripts\smoke_phase1.ps1 -Incidents      # + 3 scenarios, ~15 min
#   powershell -ExecutionPolicy Bypass -File scripts\smoke_phase1.ps1 -Restart        # + restart/dedup test, ~2.5 min
param([switch]$Incidents, [switch]$Restart, [int]$Duration = 120)
$py = ".\.venv\Scripts\python.exe"
$failed = @()
function Step($name, [scriptblock]$b) { Write-Host "== $name"; & $b; if ($LASTEXITCODE -ne 0) { $script:failed += $name } }

Step "Unit tests" { & $py -m pytest -q tests 2>&1 | Select-Object -Last 2 }
Step "Spark aggregation check (batch, local[1])" {
    docker run --rm -m 1g -v "${PWD}\streaming:/opt/cg/streaming:ro" -v "${PWD}\tests\spark:/opt/cg/tests:ro" apache/spark:3.5.5 `
        /opt/spark/bin/spark-submit --master "local[1]" --conf spark.ui.enabled=false /opt/cg/tests/spark_aggregate_check.py 2>&1 |
        Select-String "PASSED|Error|assert" | Select-Object -First 3 | Tee-Object -Variable out
    $global:LASTEXITCODE = [int](-not ($out -match "SPARK_AGGREGATE_TESTS_PASSED"))
}
Step "Docker API proxy denies writes" {
    $o = docker exec cg-collector python -c "import requests;B='http://docker-proxy:2375';print(requests.get(B+'/containers/json').status_code, requests.post(B+'/containers/cg-namenode/stop').status_code, requests.post(B+'/containers/cg-namenode/exec').status_code, requests.get(B+'/images/json').status_code)"
    Write-Host "  GET list / POST stop / POST exec / GET images -> $o"
    $global:LASTEXITCODE = [int]($o -ne "200 403 403 403")
}
Step "Pipeline end-to-end" { & $py scripts\phase1_checks.py pipeline 2>&1 | Select-String -NotMatch "Deprecation|^\s+c = " }
Step "Watermark / late / invalid events" {
    $o = & $py scripts\watermark_probe.py 2>&1 | Select-String -NotMatch "Deprecation"; $o | ForEach-Object { Write-Host "  $_" }
    $global:LASTEXITCODE = [int](-not (($o -match "on-time probe: 3") -or ($o -match "windows containing on-time probe: 3")) -or -not ($o -match "late probe: 0") -or -not ($o -match "future probe: 0"))
}
if ($Incidents) {
    foreach ($s in "datanode", "cpu", "kafka-lag") {
        Step "Incident $s ($Duration s)" {
            & $py scripts\inject.py $s --duration $Duration 2>&1 | Select-String "INJECTED|RESTORED|recovered=|baseline"
            & $py scripts\phase1_checks.py incident $s 2>&1 | Select-String -NotMatch "Deprecation|^\s+c = "
        }
    }
}
if ($Restart) { Step "Restart / idempotency" { & $py scripts\phase1_checks.py restart 2>&1 | Select-String -NotMatch "Deprecation" } }
Step "Phase 0 infrastructure still functional" {
    powershell -NoProfile -ExecutionPolicy Bypass -File scripts\smoke_test.ps1 -SkipSparkKafka 2>&1 | Select-String "PASS|FAIL|SKIP|SUMMARY|Total cg"
}
Write-Host ""
if ($failed.Count) { Write-Host "PHASE 1 SMOKE: FAILED steps: $($failed -join '; ')"; exit 1 } else { Write-Host "PHASE 1 SMOKE: ALL STEPS PASSED" }

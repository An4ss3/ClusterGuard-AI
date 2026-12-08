# ClusterGuard AI - defense demonstration driver (uses only the allow-listed injector scripts/inject.py).
#
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step preflight     # health + memory check
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step dashboard     # start + open dashboard (LIVE)
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step datanode      # S1 DataNode stop/recovery (default 90 s)
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step cpu           # S2 Spark worker CPU overload
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step kafka         # S3 Kafka backlog and drain
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step verify        # restoration checks
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step cleanup       # restore-all + clear temp control files
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step replay        # open dashboard in REPLAY (no cluster needed)
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step all           # preflight, dashboard, 3 scenarios, verify
param(
    [ValidateSet("preflight", "dashboard", "datanode", "cpu", "kafka", "verify", "cleanup", "replay", "all")]
    [string]$Step = "preflight",
    [int]$Duration = 90,
    [switch]$NoBrowser
)
$ErrorActionPreference = "Continue"
$py = ".\.venv\Scripts\python.exe"
$port = 8501
if (Test-Path .env) { $m = Select-String -Path .env -Pattern '^CG_PORT_DASHBOARD=(\d+)'; if ($m) { $port = [int]$m.Matches[0].Groups[1].Value } }
$base = "http://127.0.0.1:$port"
function Say($msg, $color = "Cyan") { Write-Host "[$((Get-Date).ToUniversalTime().ToString('HH:mm:ss'))Z] $msg" -ForegroundColor $color }

function Preflight {
    $os = Get-CimInstance Win32_OperatingSystem
    $free = [math]::Round($os.FreePhysicalMemory / 1MB, 2)
    $ac = (Get-CimInstance -Namespace root\wmi -ClassName BatteryStatus -ErrorAction SilentlyContinue | Select-Object -First 1).PowerOnline
    Say "Windows free RAM $free GB, on AC power: $ac"
    if (-not $ac) { Say "WARNING: on battery - the laptop may enter Modern Standby; plug in before the demo" "Yellow" }
    docker info --format "{{.ServerVersion}}" *> $null
    if ($LASTEXITCODE -ne 0) { Say "Docker engine not running: start Docker Desktop, or use -Step replay" "Red"; return $false }
    $ps = docker compose ps --format json | ForEach-Object { $_ | ConvertFrom-Json }
    $bad = $ps | Where-Object { $_.State -ne "running" -or ($_.Health -and $_.Health -ne "healthy") }
    Say "$(@($ps).Count) containers running, $(@($bad).Count) not running/healthy"
    $bad | ForEach-Object { Say "  $($_.Name): $($_.Status)" "Yellow" }
    & $py scripts\inject.py restore-all 2>&1 | Select-String "restore-all" | ForEach-Object { Say $_.Line }
    & $py scripts\phase1_checks.py pipeline 2>&1 | Select-String "PASS|FAIL" | ForEach-Object { Write-Host "  $_" }
    return (@($bad).Count -eq 0)
}

function Dashboard($mode = "live") {
    if ($mode -eq "live") {
        docker compose up -d --no-deps detector dashboard 2>&1 | Out-Null
        for ($i = 0; $i -lt 30; $i++) { try { if ((Invoke-WebRequest -UseBasicParsing "$base/_stcore/health" -TimeoutSec 3).Content -eq "ok") { break } } catch {}; Start-Sleep 2 }
    } else {
        # REPLAY fallback: runs on the host from the versioned artifacts; no Docker, no MongoDB needed
        try { $up = (Invoke-WebRequest -UseBasicParsing "$base/_stcore/health" -TimeoutSec 2).Content -eq "ok" } catch { $up = $false }
        if (-not $up) {
            $base = "http://127.0.0.1:8502"
            $env:CG_MONGO_URI = ""; $env:CG_DASH_MODE = "replay"
            Start-Process -FilePath (Resolve-Path ".\.venv\Scripts\streamlit.exe") -ArgumentList "run", "app.py", "--server.port=8502", "--server.address=127.0.0.1" `
                -WorkingDirectory (Resolve-Path dashboard) -WindowStyle Minimized
            for ($i = 0; $i -lt 30; $i++) { try { if ((Invoke-WebRequest -UseBasicParsing "$base/_stcore/health" -TimeoutSec 3).Content -eq "ok") { break } } catch {}; Start-Sleep 2 }
        }
    }
    $url = "$base/?mode=$mode&page=overview"
    Say "dashboard: $url"
    if (-not $NoBrowser) { Start-Process $url }
}

function Scenario($name, $extra) {
    Say "=== $name for $Duration s (restored automatically) ===" "Green"
    $cli = @("scripts\inject.py", $name, "--duration", $Duration, "--run-id", "demo") + $extra
    & $py @cli 2>&1 | Select-String "baseline|INJECTED|RESTORED|recovered=|refusing|active" | ForEach-Object { Say $_.Line }
    Say "Incident should now resolve in the dashboard within ~1.5 min (2 clear windows + pipeline latency)."
}

function Verify {
    & $py scripts\inject.py restore-all 2>&1 | Select-String "restore-all" | ForEach-Object { Say $_.Line }
    $b = (Invoke-RestMethod "http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem" -TimeoutSec 5).beans[0]
    $s = Invoke-RestMethod "http://127.0.0.1:8090/json/" -TimeoutSec 5
    Say "HDFS live=$($b.NumLiveDataNodes) dead=$($b.NumDeadDataNodes) under-replicated=$($b.UnderReplicatedBlocks) | Spark alive workers=$($s.aliveworkers)"
    $stress = docker exec cg-spark-worker-1 bash -c "pgrep -c -x yes || true"
    Say "CPU stressor processes on worker-1: $stress"
    & $py -c "import sys; sys.path.insert(0,'scripts'); from evidence import mongo_db; db=mongo_db(); print('active injections:', db.injections.count_documents({'status':'active'}), '| open incidents:', db.incidents.count_documents({'status':'open'}))"
}

function Cleanup {
    & $py scripts\inject.py restore-all 2>&1 | Select-String "restore-all" | ForEach-Object { Say $_.Line }
    # expiring control files only (project containers); nothing else is touched
    foreach ($c in "cg-kafka-consumer", "cg-kafka-producer") { docker exec $c sh -c "rm -f /tmp/cg_control.json" 2>$null }
    foreach ($c in "cg-hdfs-workload", "cg-spark-workload") { docker exec $c sh -c "rm -f /tmp/cg_intensity.json" 2>$null }
    Say "control files removed; demo injections stay in MongoDB (run_id 'demo') as ground truth"
}

switch ($Step) {
    "preflight" { if (Preflight) { Say "PREFLIGHT OK" "Green" } else { Say "PREFLIGHT: issues above (replay fallback: -Step replay)" "Yellow" } }
    "dashboard" { Dashboard "live" }
    "replay" { Dashboard "replay" }
    "datanode" { Scenario "datanode" @() }
    "cpu" { Scenario "cpu" @("--workers", "4") }
    "kafka" { Scenario "kafka-lag" @("--mode", "slow", "--delay-ms", "200") }
    "verify" { Verify }
    "cleanup" { Cleanup }
    "all" {
        if (-not (Preflight)) { Say "preflight failed - aborting" "Red"; exit 1 }
        Dashboard "live"
        Scenario "datanode" @(); Start-Sleep 60
        Scenario "cpu" @("--workers", "4"); Start-Sleep 60
        Scenario "kafka-lag" @("--mode", "slow", "--delay-ms", "200"); Start-Sleep 60
        Verify
    }
}

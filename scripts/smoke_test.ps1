# ClusterGuard AI - Phase 0 infrastructure smoke test.
# Usage (from the repo root, stack running):  powershell -ExecutionPolicy Bypass -File scripts\smoke_test.ps1 [-SkipSparkKafka]
param([switch]$SkipSparkKafka)
$ErrorActionPreference = "Continue"
$results = [ordered]@{}
function Check($name, [scriptblock]$test) {
    try { $ok = & $test } catch { Write-Host "  error: $($_.Exception.Message)"; $ok = $false }
    $results[$name] = [bool]$ok
    Write-Host ("[{0}] {1}" -f ($(if ($ok) { "PASS" } else { "FAIL" }), $name))
}
$envFile = @{}; Get-Content .env | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object { $k, $v = $_ -split '=', 2; $envFile[$k.Trim()] = $v.Trim() }

Write-Host "== 1. Container health"
Check "all long-running cg-* containers healthy" {
    $ps = docker compose ps --format json | ForEach-Object { $_ | ConvertFrom-Json }
    $ps | ForEach-Object { Write-Host ("  {0,-20} {1}" -f $_.Name, $_.Status) }
    $withHc = $ps | Where-Object { $_.Health }   # containers that define a healthcheck
    ($withHc | Where-Object { $_.Health -ne 'healthy' }).Count -eq 0 -and ($ps | Where-Object { $_.State -ne 'running' }).Count -eq 0
}

Write-Host "== 2. HDFS"
Check "2 live DataNodes (dfsadmin)" {
    $r = docker exec cg-namenode hdfs dfsadmin -report 2>$null
    ($r | Select-String "Live datanodes") | ForEach-Object { Write-Host "  $_" }
    [bool]($r | Select-String "Live datanodes \(2\)")
}
Check "file written with replication 2 on 2 distinct DataNodes (fsck)" {
    docker exec cg-namenode bash -c "head -c 5242880 /dev/urandom > /tmp/cg_smoke.bin && hdfs dfs -mkdir -p /clusterguard/smoke && hdfs dfs -put -f /tmp/cg_smoke.bin /clusterguard/smoke/" 2>$null
    $f = docker exec cg-namenode hdfs fsck /clusterguard/smoke/cg_smoke.bin -files -blocks -locations 2>$null
    $f | Select-String "repl=|Status|Average block replication" | ForEach-Object { Write-Host "  $($_.Line.Trim().Substring(0, [Math]::Min(150, $_.Line.Trim().Length)))" }
    [bool]($f | Select-String "Status: HEALTHY") -and [bool]($f | Select-String "Average block replication:\s+2\.0")
}
Check "NameNode JMX from host: 2 live, 0 under-replicated (127.0.0.1:$($envFile.CG_PORT_HDFS_UI))" {
    $j = Invoke-RestMethod "http://127.0.0.1:$($envFile.CG_PORT_HDFS_UI)/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState" -TimeoutSec 10
    $b = $j.beans[0]; Write-Host "  NumLiveDataNodes=$($b.NumLiveDataNodes) NumDeadDataNodes=$($b.NumDeadDataNodes) UnderReplicated=$($b.UnderReplicatedBlocks)"
    $b.NumLiveDataNodes -eq 2 -and $b.UnderReplicatedBlocks -eq 0
}

Write-Host "== 3. YARN"
Check "1 active NodeManager (REST from host)" {
    $m = (Invoke-RestMethod "http://127.0.0.1:$($envFile.CG_PORT_YARN_UI)/ws/v1/cluster/metrics" -TimeoutSec 10).clusterMetrics
    Write-Host "  activeNodes=$($m.activeNodes) lostNodes=$($m.lostNodes) totalMB=$($m.totalMB)"
    $m.activeNodes -eq 1
}
Check "MapReduce pi job succeeds on YARN" {
    $o = docker exec cg-hdfs-workload bash -c "timeout 300 yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.3.jar pi 2 100 2>&1"
    $o | Select-String "Job job_.* completed|Estimated value" | ForEach-Object { Write-Host "  $($_.Line.Trim())" }
    [bool]($o | Select-String "completed successfully")
}

Write-Host "== 4. Spark"
Check "2 ALIVE workers registered (master JSON from host)" {
    $s = Invoke-RestMethod "http://127.0.0.1:$($envFile.CG_PORT_SPARK_UI)/json/" -TimeoutSec 10
    Write-Host "  status=$($s.status) aliveworkers=$($s.aliveworkers) cores=$($s.cores) coresused=$($s.coresused) apps=$(($s.activeapps | ForEach-Object name) -join ',')"
    $s.aliveworkers -eq 2
}
Check "Spark workload wrote Parquet to HDFS" {
    $l = docker exec cg-namenode hdfs dfs -ls /clusterguard/workload/spark 2>$null
    $runs = @($l | Select-String "run_"); Write-Host "  parquet runs in HDFS: $($runs.Count)"
    $runs.Count -ge 1
}

Write-Host "== 5. Kafka"
Check "topics exist" {
    $t = docker exec cg-kafka kafka-topics --bootstrap-server kafka:29092 --list 2>$null
    Write-Host "  $($t -join ', ')"
    (@('cg.metrics.raw','cg.features','cg.workload.events') | Where-Object { $t -notcontains $_ }).Count -eq 0
}
Check "console producer -> consumer round trip (internal listener)" {
    $marker = "smoke-" + [guid]::NewGuid().ToString("N").Substring(0, 8)
    docker exec cg-kafka bash -c "echo '$marker' | kafka-console-producer --bootstrap-server kafka:29092 --topic cg.smoke" 2>$null
    $c = docker exec cg-kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic cg.smoke --from-beginning --timeout-ms 10000 2>$null
    [bool]($c | Select-String $marker)
}
Check "host producer -> consumer via 127.0.0.1:$($envFile.CG_PORT_KAFKA) (kafka-python)" {
    $py = @"
import json, uuid
from kafka import KafkaProducer, KafkaConsumer
bs = '127.0.0.1:$($envFile.CG_PORT_KAFKA)'
m = 'host-' + uuid.uuid4().hex[:8]
p = KafkaProducer(bootstrap_servers=bs, value_serializer=lambda v: json.dumps(v).encode())
p.send('cg.smoke', {'schema': 'cg.smoke.v1', 'marker': m}).get(timeout=10); p.flush(); p.close()
c = KafkaConsumer('cg.smoke', bootstrap_servers=bs, auto_offset_reset='earliest', consumer_timeout_ms=8000, group_id='cg-smoke-' + m)
ok = any(m in r.value.decode() for r in c); c.close()
print('HOST_KAFKA_OK' if ok else 'HOST_KAFKA_FAIL')
"@
    $o = $py | python - 2>&1; Write-Host "  $($o | Select-Object -Last 1)"
    [bool]($o | Select-String "HOST_KAFKA_OK")
}
$free = (Invoke-RestMethod "http://127.0.0.1:$($envFile.CG_PORT_SPARK_UI)/json/" -TimeoutSec 10) | ForEach-Object { $_.cores - $_.coresused }
if (-not $SkipSparkKafka -and $free -lt 1) {
    Write-Host "[SKIP] Spark <-> Kafka batch job: no free Spark cores ($free); connector is exercised continuously by cg-streaming (see smoke_phase1.ps1)"
    $SkipSparkKafka = $true
}
if (-not $SkipSparkKafka) {
    Check "Spark <-> Kafka connector (spark-sql-kafka-0-10 3.5.5, batch write+read)" {
        docker compose --profile tools up -d spark-client 2>$null | Out-Null
        $o = docker exec cg-spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
            --conf spark.jars.ivy=/opt/cg/ivy --conf spark.cores.max=1 --conf spark.executor.memory=512m `
            --conf spark.driver.host=spark-client --conf spark.ui.enabled=false `
            --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/cg/smoke/spark_kafka_smoke.py 2>&1
        $line = $o | Select-String "SMOKE_SPARK_KAFKA"; Write-Host "  $line"
        docker compose --profile tools stop spark-client 2>$null | Out-Null
        [bool]($line -match "rows_with_marker=([1-9]\d*)")
    }
}

Write-Host "== 6. MongoDB"
Check "cg_app authenticates and can write/read/delete in '$($envFile.CG_MONGO_DB)'" {
    $js = "const r = db.smoke.insertOne({ts: new Date(), k: 'smoke'}); const n = db.smoke.countDocuments({_id: r.insertedId}); db.smoke.drop(); print('MONGO_RW=' + n + ' collections=' + db.getCollectionNames().sort().join(','))"
    $o = docker exec cg-mongodb mongosh --quiet "mongodb://$($envFile.CG_MONGO_APP_USER):$($envFile.CG_MONGO_APP_PASSWORD)@localhost:27017/$($envFile.CG_MONGO_DB)?authSource=$($envFile.CG_MONGO_DB)" --eval $js 2>&1
    Write-Host "  $o"
    [bool]($o -match "MONGO_RW=1")
}
Check "unauthenticated access is refused" {
    $o = docker exec cg-mongodb mongosh --quiet "mongodb://localhost:27017/$($envFile.CG_MONGO_DB)" --eval "db.windows.countDocuments({})" 2>&1
    [bool]($o -match "requires authentication|Unauthorized")
}
Check "MongoDB port reachable from host (127.0.0.1:$($envFile.CG_PORT_MONGO))" {
    $c = New-Object Net.Sockets.TcpClient; $c.Connect("127.0.0.1", [int]$envFile.CG_PORT_MONGO); $ok = $c.Connected; $c.Close(); $ok
}

Write-Host "== 7. Resources"
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}" $(docker compose ps -q)
$total = (docker stats --no-stream --format "{{.MemUsage}}" $(docker compose ps -q) | ForEach-Object {
    $u = ($_ -split ' / ')[0]; if ($u -match '([\d.]+)GiB') { [double]$Matches[1] * 1024 } elseif ($u -match '([\d.]+)MiB') { [double]$Matches[1] } else { 0 } } | Measure-Object -Sum).Sum
Write-Host ("Total cg-* container memory: " + [Math]::Round($total) + " MiB")

$failed = @($results.GetEnumerator() | Where-Object { -not $_.Value })
Write-Host ""; Write-Host "SUMMARY: $($results.Count - $failed.Count)/$($results.Count) checks passed"
if ($failed.Count) { $failed | ForEach-Object { Write-Host "  FAILED: $($_.Key)" }; exit 1 }

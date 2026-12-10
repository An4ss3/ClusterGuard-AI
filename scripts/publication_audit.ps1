# ClusterGuard AI - pre-publication audit (read-only, output redacted).
# Usage: powershell -ExecutionPolicy Bypass -File scripts\publication_audit.ps1
# Exit 0 = no finding. Never prints secret values.
$fail = 0
function Finding($msg) { Write-Host "[FINDING] $msg"; $script:fail++ }
function Ok($msg) { Write-Host "[OK] $msg" }

Write-Host "== Repository state"
$remotes = @(git remote)
if ($remotes.Count) { Finding "remotes configured: $($remotes -join ', ')" } else { Ok "no remote configured" }
$revs = @(git rev-list --all)
Write-Host "  commits reachable from all refs: $($revs.Count); branches: $((git branch --format='%(refname:short)') -join ', '); tags: $(@(git tag).Count); stashes: $(@(git stash list).Count)"
$unreach = @(git fsck --unreachable --no-reflogs 2>$null)
Write-Host "  unreachable objects: $($unreach.Count)"

Write-Host "== Gitleaks (history, all reachable commits)"
# Uses a local gitleaks binary when CG_GITLEAKS points to one (no Docker needed), otherwise the pinned container image.
if ($env:CG_GITLEAKS -and (Test-Path $env:CG_GITLEAKS)) { & $env:CG_GITLEAKS git . --redact --no-banner --log-opts="--all" --exit-code 3 *> $null }
else { docker run --rm -v "${PWD}:/repo" ghcr.io/gitleaks/gitleaks:v8.30.1 git /repo --redact --no-banner --exit-code 3 *> $null }
if ($LASTEXITCODE -eq 3) { Finding "gitleaks reported leaks in history (rerun with -v --redact to see locations)" }
elseif ($LASTEXITCODE -ne 0) { Finding "gitleaks did not run (exit $LASTEXITCODE)" } else { Ok "gitleaks: no leaks in $($revs.Count) commits" }

Write-Host "== Actual local secret values (.env) in any commit"
if (Test-Path .env) {
    $vals = Get-Content .env | Where-Object { $_ -match '^\s*CG_[A-Z_]*PASSWORD=' } | ForEach-Object { ($_ -split '=', 2)[1].Trim() } | Where-Object { $_.Length -ge 8 }
    $hit = $false
    foreach ($r in $revs) { foreach ($v in $vals) { if (git grep -l -F -e $v $r 2>$null) { $hit = $true } } }
    if ($hit) { Finding "a password from .env appears in a commit" } else { Ok "no .env password value in any commit ($($vals.Count) values checked)" }
}

Write-Host "== Files that must never be committed"
$paths = git log --all --name-only --pretty=format: | Sort-Object -Unique | Where-Object { $_ }
$bad = $paths | Where-Object { $_ -match '(^|/)\.env$|\.pem$|\.key$|id_rsa|\.joblib$|\.pkl$|checkpoint|\.log$|\.jsonl(\.gz)?$|^data/|^\.venv/|__pycache__|ivy|\.parquet$|\.err$' }
if ($bad) { $bad | ForEach-Object { Finding "committed path: $_" } } else { Ok "no .env, data, logs, checkpoints, caches or model binaries in history ($($paths.Count) paths)" }
$big = git rev-list --all --objects | ForEach-Object { $p = $_ -split ' ', 2; if ($p.Count -eq 2) { [pscustomobject]@{ sha = $p[0]; path = $p[1] } } } |
    ForEach-Object { $s = [int](git cat-file -s $_.sha); if ($s -gt 500KB) { "$($_.path) $([math]::Round($s / 1KB)) KB" } }
if ($big) { $big | ForEach-Object { Finding "large object: $_" } } else { Ok "no object > 500 KB in history" }

Write-Host "== Personal data / local paths / private addresses (all commits)"
# Search terms are built at runtime so this script never matches itself; the user name, e-mail
# domain and home path are taken from the local machine, not written in the repository.
$me = $env:USERNAME
$terms = @($env:USERPROFILE, $me, ("@" + "gmail"), ("C:" + "\TP-"), ("BEGIN " + "RSA"), ("BEGIN " + "OPENSSH"),
           ("PRIVATE " + "KEY-----"), ("gh" + "p_"), ("AK" + "IA"), ("xo" + "xb-"), ("192." + "168."), ("/ho" + "me/"))
$self = @("scripts/publication_audit.ps1")
foreach ($t in $terms) {
    $n = 0; foreach ($r in $revs) { $n += @(git grep -i -F -e $t $r -- . ($self | ForEach-Object { ":!$_" }) 2>$null).Count }
    if ($n) { Finding "a personal/sensitive term (#$([array]::IndexOf($terms, $t))) found $n time(s) in history" }
}
$uris = foreach ($r in $revs) { git grep -h -o -E -e 'mongodb://[^ ]+' $r -- . ":!scripts/publication_audit.ps1" 2>$null }
$literal = $uris | Where-Object { $_ -notmatch '\$\{|\{ENV|\$\(|<pwd>|localhost:27017/' } | Sort-Object -Unique
if ($literal) { $literal | ForEach-Object { Finding "connection string with literal credentials: $($_ -replace ':[^:@/]+@', ':<redacted>@')" } } else { Ok "all MongoDB URIs are templated ($(@($uris).Count) occurrences)" }
Write-Host "  (commit author metadata is reported below; it is not checked automatically)"

Write-Host "== Commit metadata"
$mails = git log --all --format="%ae%n%ce" | Sort-Object -Unique
$bad = $mails | Where-Object { $_ -notmatch '@users\.noreply\.github\.com$' }
if ($bad) { Finding "$(@($bad).Count) author/committer address(es) are not GitHub no-reply addresses" } else { Ok "all author/committer addresses are GitHub no-reply ($(@($mails).Count) distinct)" }
git log --all --format="  %h %an <%ae> %ad" --date=short | Sort-Object -Unique

Write-Host ""
if ($fail) { Write-Host "AUDIT: $fail finding(s)"; exit 1 } else { Write-Host "AUDIT: no findings" }

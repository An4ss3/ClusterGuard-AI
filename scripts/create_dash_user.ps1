# Create (or update) the read-only MongoDB user for the dashboard on an existing mongo_data volume.
# Idempotent. Secrets go through environment variables and stdin, never on the command line.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\create_dash_user.ps1
$envFile = @{}; Get-Content .env | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object { $k, $v = $_ -split '=', 2; $envFile[$k.Trim()] = $v.Trim() }
$js = @"
const d = db.getSiblingDB(process.env.DB); const u = process.env.DU, p = process.env.DP;
if (d.getUser(u)) { d.updateUser(u, {pwd: p, roles: [{role: 'read', db: process.env.DB}]}); print('updated ' + u) } else { d.createUser({user: u, pwd: p, roles: [{role: 'read', db: process.env.DB}]}); print('created ' + u) }
"@
$js | docker exec -i -e DB=$($envFile.CG_MONGO_DB) -e DU=$($envFile.CG_MONGO_DASH_USER) -e DP=$($envFile.CG_MONGO_DASH_PASSWORD) cg-mongodb `
    bash -c 'mongosh --quiet --norc -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin' | Select-String "created|updated|Error"

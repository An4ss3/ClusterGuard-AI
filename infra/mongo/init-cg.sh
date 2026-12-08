#!/bin/bash
# Runs once, on first start of an empty mongo_data volume (docker-entrypoint-initdb.d).
# Creates the application user and the ClusterGuard collections/indexes.
set -e
mongosh --quiet -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin <<EOF
const dbName = "${CG_MONGO_DB}";
const cg = db.getSiblingDB(dbName);
cg.createUser({ user: "${CG_MONGO_APP_USER}", pwd: "${CG_MONGO_APP_PASSWORD}",
                roles: [{ role: "readWrite", db: dbName }] });
if ("${CG_MONGO_DASH_USER}" !== "") {
  cg.createUser({ user: "${CG_MONGO_DASH_USER}", pwd: "${CG_MONGO_DASH_PASSWORD}", roles: [{ role: "read", db: dbName }] });
}

cg.createCollection("metrics");
cg.metrics.createIndex({ ts: 1 }, { expireAfterSeconds: 172800 });
cg.metrics.createIndex({ entity: 1, metric: 1, ts: -1 });

cg.createCollection("windows");
cg.windows.createIndex({ window_start: 1 }, { unique: true });

cg.createCollection("incidents");
cg.incidents.createIndex({ start: -1 });
cg.incidents.createIndex({ status: 1 });

cg.createCollection("experiments");
cg.experiments.createIndex({ run_id: 1 }, { unique: true });

cg.createCollection("models");
cg.models.createIndex({ version: 1 }, { unique: true });
print("clusterguard init done");
EOF

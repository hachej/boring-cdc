#!/usr/bin/env bash
set -Eeuo pipefail
ulimit -c 0
repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
work=$(mktemp -d /var/tmp/article4-views.XXXXXX)
project="article4-views-$RANDOM-$$"
container="$project-ch"
connector_pid=
stage=setup
cleanup() {
  local result=$?
  if (( result != 0 )); then
    printf 'E_ARTICLE4_VIEWS stage=%s exit=%s\n' "$stage" "$result" >&2
    if [[ -f "$work/connector.log" ]]; then
      grep -oE '(code=|fingerprint=)[A-Z0-9_]+' "$work/connector.log" | sort -u >&2 || true
    fi
  fi
  if [[ -n "$connector_pid" ]]; then kill -TERM "$connector_pid" 2>/dev/null || true; wait "$connector_pid" || true; fi
  docker container stop "$container" >/dev/null 2>&1 || true
  BORING_CDC_POSTGRES_PASSWORD_FILE="$work/postgres_password" docker compose -p "$project" -f compose.yaml -f "$work/ports.yml" down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
umask 077
openssl rand -hex 24 >"$work/postgres_password"
export BORING_CDC_POSTGRES_PASSWORD_FILE="$work/postgres_password"
export PGPASSWORD
PGPASSWORD=$(cat "$work/postgres_password")
cat >"$work/ports.yml" <<'YAML'
services:
  postgres:
    ports: ["127.0.0.1::5432"]
YAML
pg_compose() { docker compose -p "$project" -f compose.yaml -f "$work/ports.yml" "$@"; }
pg_compose up -d --wait postgres >/dev/null
pg_endpoint=$(pg_compose port postgres 5432)
pg_port=${pg_endpoint##*:}
pg() { psql -X -h 127.0.0.1 -p "$pg_port" -U boring_cdc -d boring_cdc -v ON_ERROR_STOP=1 "$@"; }
[[ "$(pg -Atqc 'SHOW server_version')" == 17.6* ]]

openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj '/CN=article4-fixture-ca' \
  -keyout "$work/ca.key" -out "$work/ca.crt" >/dev/null 2>&1
openssl req -nodes -newkey rsa:2048 -subj '/CN=127.0.0.1' \
  -keyout "$work/server.key" -out "$work/server.csr" >/dev/null 2>&1
printf 'subjectAltName=IP:127.0.0.1\n' >"$work/server.ext"
openssl x509 -req -in "$work/server.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
  -days 1 -extfile "$work/server.ext" -out "$work/server.crt" >/dev/null 2>&1
chmod 644 "$work/server.key" "$work/server.crt"
cat >"$work/https.xml" <<'XML'
<clickhouse>
  <https_port>8443</https_port>
  <openSSL><server>
    <certificateFile>/etc/clickhouse-server/tls/server.crt</certificateFile>
    <privateKeyFile>/etc/clickhouse-server/tls/server.key</privateKeyFile>
    <verificationMode>none</verificationMode>
  </server></openSSL>
</clickhouse>
XML
chmod 644 "$work/https.xml"
ch_password=$(openssl rand -hex 24)
printf 'CLICKHOUSE_USER=bcdc_probe\nCLICKHOUSE_PASSWORD=%s\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\n' "$ch_password" >"$work/ch.env"
docker run --rm -d --name "$container" --platform linux/amd64 -p 127.0.0.1::8443 --env-file "$work/ch.env" \
  -v "$work/https.xml:/etc/clickhouse-server/config.d/article4-https.xml:ro" \
  -v "$work/server.crt:/etc/clickhouse-server/tls/server.crt:ro" \
  -v "$work/server.key:/etc/clickhouse-server/tls/server.key:ro" \
  docker.io/clickhouse/clickhouse-server:25.8.2.29@sha256:74c213b4d4cb4854c2497694df0c2d153c041003eadbb0457ae62c28cb8d723f >/dev/null
ch() { docker exec "$container" clickhouse-client --user bcdc_probe --password "$ch_password" "$@"; }
ch_input() { docker exec -i "$container" clickhouse-client --user bcdc_probe --password "$ch_password" "$@"; }
for _ in $(seq 1 90); do
  if ch -q 'SELECT version()' >"$work/ch.version" 2>/dev/null; then break; fi
  sleep 1
done
[[ "$(cat "$work/ch.version")" == 25.8.2.29 ]]
ch_input --multiquery <contracts/clickhouse/ddl.sql
ch -q 'CREATE DATABASE bench'
ch_endpoint=$(docker port "$container" 8443/tcp)
ch_port=${ch_endpoint##*:}
export SSL_CERT_FILE="$work/ca.crt"
export CH_RUNTIME="https://bcdc_probe:$ch_password@127.0.0.1:$ch_port" CH_MAINT
CH_MAINT=$CH_RUNTIME

stage=bootstrap
admin_password=$(openssl rand -hex 24)
runtime_password=$(openssl rand -hex 24)
control_password=$(openssl rand -hex 24)
pg -v "admin_password=$admin_password" -v "runtime_password=$runtime_password" \
  -v "control_password=$control_password" -v "application_password=$(openssl rand -hex 24)" \
  <scripts/setup/durable_simple_prerequisites.sql >/dev/null
pg -q <<'SQL'
ALTER TABLE public.orders RENAME COLUMN total TO amount_cents;
ALTER TABLE public.orders ALTER COLUMN amount_cents TYPE bigint, ALTER COLUMN amount_cents SET NOT NULL,
  ADD COLUMN status text NOT NULL, ADD COLUMN items text NOT NULL, ADD COLUMN note text,
  ADD COLUMN small smallint, ADD COLUMN medium integer, ADD COLUMN label varchar, ADD COLUMN paid boolean;
ALTER TABLE public.orders ALTER COLUMN items SET STORAGE EXTERNAL;
INSERT INTO public.orders (id,amount_cents,status,items) VALUES (-7, 1200, 'new', repeat('a',10000));
SQL
export PG_ADMIN="postgresql://boring_cdc_admin:$admin_password@127.0.0.1:$pg_port/boring_cdc?sslmode=disable"
export PG_RUNTIME="postgresql://boring_cdc_runtime:$runtime_password@127.0.0.1:$pg_port/boring_cdc?sslmode=disable"
export PG_CONTROL="postgresql://boring_cdc_control_writer:$control_password@127.0.0.1:$pg_port/boring_cdc?sslmode=disable"
run="$work/run"
mkdir -p "$run/state/tmp" "$run/state/spool" "$run/archive/root"
read -r status_port metrics_port < <(python3 - <<'PY'
import socket
with socket.socket() as a, socket.socket() as b:
    for s in (a, b):
        s.bind(("127.0.0.1", 0))
    print(a.getsockname()[1], b.getsockname()[1])
PY
)
sed -e 's/total = "numeric:nullable"/amount_cents = "int8:not-null", status = "text:not-null", items = "text:not-null", note = "text:nullable", small = "int2:nullable", medium = "int4:nullable", label = "varchar:nullable", paid = "bool:nullable"/' \
  -e 's/verify_tls = true/verify_tls = false/' \
  -e 's/unsafe_local_experiment = false/unsafe_local_experiment = true/' \
  -e "s#127.0.0.1:8787#127.0.0.1:$status_port#" -e "s#127.0.0.1:8788#127.0.0.1:$metrics_port#" \
  -e "s#https://clickhouse.local:8443#https://127.0.0.1:$ch_port#" \
  tests/fixtures/m1_config/representative.toml >"$run/boring-cdc.toml"
cargo build --quiet --locked --bin boring-cdc --example article4_views
target_dir=${CARGO_TARGET_DIR:-"$repo/target"}
target_dir=$(cd "$target_dir" && pwd)
binary="$target_dir/debug/boring-cdc"
(
  cd "$run"
  unset BORING_CDC_POSTGRES_PASSWORD_FILE
  confirmation=$(env -u PG_ADMIN -u PG_CONTROL -u PG_RUNTIME -u CH_MAINT -u CH_RUNTIME "$binary" init --dry-run --json)
  token=$(jq -er '.data.confirm_token' <<<"$confirmation")
  env -u PG_CONTROL -u PG_RUNTIME -u CH_RUNTIME "$binary" init --confirm --confirm-token "$token" --json >"$work/init.json"
)
(
  cd "$run"
  exec env -u BORING_CDC_POSTGRES_PASSWORD_FILE -u PG_ADMIN -u CH_MAINT "$binary" run --bootstrap
) >"$work/connector.log" 2>&1 &
connector_pid=$!

wait_for_rows() {
  local predicate=$1 expected=$2 deadline=$((SECONDS+120))
  until [[ "$(ch -q "SELECT count() FROM boring_cdc.event_history_v1 WHERE capture_epoch=1 AND generation=1 AND ($predicate)")" == "$expected" ]]; do
    kill -0 "$connector_pid"
    (( SECONDS < deadline ))
    sleep .2
  done
}
wait_for_rows "operation='snapshot'" 1
pg -qc "UPDATE public.orders SET amount_cents=-4321 WHERE id=-7"
wait_for_rows "operation='update'" 1
printf 'ARTICLE4_VIEWS_SNAPSHOT_AND_WAL_OK\n'

stage=lifecycle
pg -q <<'SQL'
INSERT INTO public.orders VALUES (2,250,'paid','move',NULL,NULL,NULL,NULL,NULL),
  (3,80,'new','delete',NULL,NULL,NULL,NULL,NULL),
  (4,91,'paid','kept','',-32768,-2147483648,'漢字',false);
UPDATE public.orders SET id=12, items='fresh items', small=32767,medium=2147483647,label='',paid=true WHERE id=2;
DELETE FROM public.orders WHERE id=3;
UPDATE public.orders SET items=repeat('é',6000) WHERE id=-7;
UPDATE public.orders SET status='paid' WHERE id=-7;
SQL
wait_for_rows "operation='update'" 5
pg -Atqc 'SELECT row_to_json(orders) FROM public.orders ORDER BY id' >"$work/postgres.jsonl"
kill -TERM "$connector_pid"
wait "$connector_pid"
connector_pid=

stage=convergence
lid=$(ch -q 'SELECT DISTINCT logical_table_id FROM boring_cdc.event_history_v1 WHERE capture_epoch=1 AND generation=1')
[[ "$lid" =~ ^[0-9a-f]{64}$ ]]
ch -q "INSERT INTO boring_cdc.event_history_v1 SELECT * FROM boring_cdc.event_history_v1 WHERE capture_epoch=1 AND generation=1 AND batch_id=(SELECT any(batch_id) FROM boring_cdc.event_history_v1 WHERE operation='insert')"
[[ "$(ch -q 'SELECT count()>uniqExact(connector_event_id) FROM boring_cdc.event_history_v1 WHERE generation=1')" == 1 ]]
select_generation() {
  ch -q "INSERT INTO boring_cdc.generation_selectors_v1 SELECT 1,$1,$1,repeat('a',64),repeat('b',64),repeat('c',64)"
  [[ "$(ch -q 'SELECT count() FROM boring_cdc.selector_conflicts_v1 WHERE capture_epoch=1')" == 0 ]]
  [[ "$(ch -q 'SELECT generation FROM boring_cdc.live_generation_v1 WHERE capture_epoch=1')" == "$1" ]]
}
stmt="$target_dir/debug/examples/article4_views"
"$stmt" "$run/boring-cdc.toml" "$run/state/boring.db" >"$work/views.sql"
ch_input --multiquery <"$work/views.sql"
[[ "$(ch -q "SELECT count() FROM system.tables WHERE database='boring_cdc'")" == 6 ]]
[[ "$(ch -q 'SELECT count() FROM bench.orders_current')" == 0 ]]
select_generation 1
[[ "$(ch -q 'SELECT count() FROM boring_cdc.event_identity_conflicts_v1 WHERE capture_epoch=1 AND generation=1')" == 0 ]]

stage=refusal
sed 's/small = "int2:nullable"/small = "numeric:nullable"/' "$run/boring-cdc.toml" >"$work/unsupported.toml"
if "$stmt" "$work/unsupported.toml" "$run/state/boring.db" >"$work/refusal.sql" 2>"$work/refusal.err"; then exit 1; fi
[[ ! -s "$work/refusal.sql" ]]
grep -q 'unsupported PostgreSQL type numeric for public.orders.small' "$work/refusal.err"
python3 - "$work/ambiguous.sqlite" <<'PY'
import sqlite3
import sys

with sqlite3.connect(sys.argv[1]) as db:
    db.executescript("""
        CREATE TABLE source_state(capture_epoch TEXT, source_system_id TEXT, database_id TEXT);
        INSERT INTO source_state VALUES ('1','2','3'), ('2','2','3');
    """)
PY
if "$stmt" "$run/boring-cdc.toml" "$work/ambiguous.sqlite" >"$work/refusal.sql" 2>"$work/refusal.err"; then exit 1; fi
[[ ! -s "$work/refusal.sql" ]]
grep -q 'expected one initialized capture epoch' "$work/refusal.err"

stage=convergence
compare() {
  ch_input --param_capture_epoch=1 --param_logical_table_id="$lid" --format JSONEachRow \
    --queries-file /dev/stdin <contracts/clickhouse/canonical-query.sql >"$work/canonical.jsonl"
  ch --output_format_json_quote_64bit_integers=0 \
    -q 'SELECT * FROM bench.orders_current ORDER BY id FORMAT JSONEachRow' >"$work/view.jsonl"
  python3 scripts/e2e/article4_views_oracle.py "$work/postgres.jsonl" "$work/canonical.jsonl" "$work/view.jsonl"
}
compare
[[ "$(ch -q 'SELECT status, sum(amount_cents) FROM bench.orders_current GROUP BY status')" == $'paid\t-3980' ]]
[[ "$(ch -q "SELECT cell.2 FROM boring_cdc.event_history_v1 ARRAY JOIN columns AS cell WHERE generation=1 AND JSONExtractInt(canonical_key,1,'value')=-7 AND cell.1=3 ORDER BY lsn_u64 DESC, origin_rank DESC LIMIT 2")" == $'unchanged_toast\nexplicit_value' ]]

stage=absent_schema_cell
ch -q "INSERT INTO boring_cdc.event_history_v1
SELECT * REPLACE(toUInt64(2) AS generation,
  arrayMap(cell -> if(cell.1=4 AND cell.2='explicit_null' AND JSONExtractInt(canonical_key,1,'value')=-7,
    (cell.1,CAST('absent_for_schema' AS Enum8('absent_for_schema'=0,'explicit_null'=1,'unchanged_toast'=2,'explicit_value'=3)),toUInt32(0),toInt32(0),''),cell),columns) AS columns)
FROM boring_cdc.event_history_v1 WHERE capture_epoch=1 AND generation=1"
[[ "$(ch -q "SELECT groupUniqArray(toString(cell.2)) FROM boring_cdc.event_history_v1 ARRAY JOIN columns AS cell WHERE cell.1=4 AND JSONExtractInt(canonical_key,1,'value')=-7 AND generation=1")" == "['explicit_null']" ]]
[[ "$(ch -q "SELECT groupUniqArray(toString(cell.2)) FROM boring_cdc.event_history_v1 ARRAY JOIN columns AS cell WHERE cell.1=4 AND JSONExtractInt(canonical_key,1,'value')=-7 AND generation=2")" == "['absent_for_schema']" ]]
select_generation 2
compare

reject_reads() {
  local query
  for query in 'SELECT * FROM bench.orders_current' 'SELECT count() FROM bench.orders_current' \
    'SELECT * FROM bench.orders_current WHERE id=4' 'SELECT * FROM bench.orders_current WHERE id=9999'; do
    if ch -q "$query" >"$work/guard.out" 2>"$work/guard.err"; then
      printf 'Integrity guard accepted %s\n' "$query" >&2
      exit 1
    fi
    grep -q 'BCDC_CH_INTEGRITY_CONFLICT' "$work/guard.err" || { cat "$work/guard.err" >&2; exit 1; }
  done
}
stage=payload_conflict
ch -q "INSERT INTO boring_cdc.event_history_v1 SELECT * REPLACE(repeat('e',64) AS payload_hash)
  FROM boring_cdc.event_history_v1 WHERE generation=2 AND operation='snapshot' LIMIT 1"
[[ "$(ch -q 'SELECT count() FROM boring_cdc.event_identity_conflicts_v1 WHERE capture_epoch=1 AND generation=2')" == 1 ]]
reject_reads

stage=orphan_toast
ch -q "INSERT INTO boring_cdc.event_history_v1 SELECT * REPLACE(toUInt64(3) AS generation)
  FROM boring_cdc.event_history_v1 WHERE generation=1"
select_generation 3
ch -q "INSERT INTO boring_cdc.event_history_v1 SELECT * REPLACE(
  'orphan' AS canonical_key, repeat('f',64) AS connector_event_id,
  arrayFilter(cell -> cell.1=3,columns) AS columns)
  FROM boring_cdc.event_history_v1 WHERE generation=3 AND arrayExists(cell -> cell.1=3 AND cell.2='unchanged_toast',columns) LIMIT 1"
[[ "$(ch -q "SELECT count() FROM boring_cdc.event_history_v1 WHERE generation=3 AND canonical_key='orphan'")" == 1 ]]
[[ "$(ch -q 'SELECT count() FROM boring_cdc.event_identity_conflicts_v1 WHERE capture_epoch=1 AND generation=3')" == 0 ]]
reject_reads

stage=selector_conflict
ch -q "INSERT INTO boring_cdc.generation_selectors_v1 SELECT 1,3,2,repeat('a',64),repeat('b',64),repeat('d',64)"
[[ "$(ch -q 'SELECT count() FROM boring_cdc.selector_conflicts_v1 WHERE capture_epoch=1')" == 1 ]]
reject_reads

printf 'ARTICLE4_VIEWS_OK postgres=17.6 clickhouse=25.8.2.29 selectors=fixture_only\n'

"""Canonical decoding, control replay, and query comparisons."""

import base64
import collections
import hashlib
import json
import sqlite3
import tempfile

from article4_fixture import CANONICAL, HISTORY, REPO, SPOOL_BUDGET, check


FULL = "bench.orders_full"
NAIVE = "bench.orders_naive"
CANONICAL_SQL = (REPO / CANONICAL).read_text()
FIELDS = ("id", "status", "amount_cents", "items")
TYPES = (20, 25, 20, 25)
SOURCE_ORDER = "lsn_u64,origin_rank,transaction_ordinal,mutation_ordinal,connector_event_id"
ORACLE_SQL = "SELECT id, status, amount_cents, md5(items) FROM public.orders ORDER BY id;"
STATUS = ("paid", "shipped", "delivered")


def key(row):
    return int(json.loads(row["canonical_key"])[0]["value"])


def cell_value(cell):
    column, state, oid, _, encoded = cell
    check(TYPES[column] == oid, "history cell type differs from fixture layout")
    if state in ("explicit_null", "absent_for_schema", 0, 1):
        return None
    check(state in ("explicit_value", 3), "expected an explicit cell value")
    raw = base64.b64decode(encoded + "=" * (-len(encoded) % 4), altchars=b"-_", validate=True)
    if oid == 20:
        check(len(raw) == 8, "invalid int8 width")
        return int.from_bytes(raw, "big", signed=True)
    return raw.decode()


def decoded(row):
    cells = {c[0]: c for c in row["explicit_cells"]}
    check(len(row["explicit_cells"]) == len(FIELDS) and set(cells) == set(range(len(FIELDS))),
          "canonical row does not match fixture columns")
    values = {name: cell_value(cells[i]) for i, name in enumerate(FIELDS)}
    check(values["id"] == key(row), "canonical cell id differs from key")
    return values


def scope_parameters(scope):
    return {"param_capture_epoch": scope["capture_epoch"], "param_logical_table_id": scope["logical_table_id"]}


def canonical(ch, scope, *, query_id=None, **settings):
    return ch.iter_rows(CANONICAL_SQL, params={**scope_parameters(scope), **settings}, query_id=query_id)


def s3_rows(rows):
    return map(decoded, rows)


def read_oracle(ch):
    rows = {}
    for line in ch.pg(ORACLE_SQL).splitlines():
        id_text, status, amount, md5 = line.split("|")
        check(int(id_text) not in rows, "duplicate PostgreSQL oracle key")
        rows[int(id_text)] = (status, int(amount), md5)
    check(bool(rows), "empty PostgreSQL oracle")
    return rows


def digest(rows):
    return hashlib.sha256(json.dumps(rows, separators=(",", ":"), sort_keys=True).encode()).hexdigest()


def oracle_digest(oracle):
    checksum = hashlib.sha256()
    for k in sorted(oracle):
        checksum.update(row_signature(k, *oracle[k]))
    return checksum.hexdigest()


def items_hash(value):
    return None if value is None else hashlib.md5(value.encode(), usedforsecurity=False).hexdigest()


def row_signature(key, status, amount, md5):
    return bytes.fromhex(digest((key, status, amount, md5)))


def scan_state(rows, oracle, deleted, *, visible=None, sample_key=None):
    counts = collections.Counter()
    by_status = collections.Counter()
    sums = collections.Counter()
    wrong_keys = set()
    non_toast = wrong_items = empty = null = rows_read = checksum = 0
    point = []
    example = None
    for row in rows:
        k, status, amount, items = (row[name] for name in FIELDS)
        counts[k] += 1
        rows_read += 1
        value = status, amount, items_hash(items)
        signature = row_signature(k, *value)
        if visible is not None:
            check(visible(signature), "plain scan returned a row absent from replay")
        checksum += int.from_bytes(signature, "big")
        by_status[status] += 1
        sums[status] += amount
        if k == 1:
            point.append({"id": k, "status": status, "amount_cents": amount, "items_md5": value[2]})
        if k == sample_key:
            example = row
        empty += items == ""
        null += items is None
        if k in oracle:
            non_toast += value[:2] != oracle[k][:2]
            if value[2] != oracle[k][2]:
                wrong_items += 1
                wrong_keys.add(k)
    correctness = {
        "rows": rows_read, "distinct_keys": len(counts), "duplicate_rows": rows_read - len(counts),
        "deleted_rows": sum(counts[k] for k in deleted), "missing_keys": len(oracle.keys() - counts.keys()),
        "extra_keys": len(counts.keys() - oracle.keys()), "wrong_non_toast": non_toast,
        "wrong_items": wrong_items, "null_items": null, "empty_items": empty,
        "state_sha256": f"{checksum % (1 << 256):064x}",
        "wrong_items_keys_sha256": digest(sorted(wrong_keys)),
    }
    analyst = {
        "A1": [{"status": s, "orders": by_status[s]} for s in sorted(by_status)],
        "A2": [{"status": s, "cents": sums[s]} for s in sorted(sums)],
        "A3": point, "A4": [{"null_or_empty": null + empty}],
    }
    return correctness, wrong_keys, analyst, example


def oracle_analyst(oracle, null_keys):
    by_status = collections.Counter()
    sums = collections.Counter()
    empty_hash = items_hash("")
    null_or_empty = 0
    for k, (status, amount, md5) in oracle.items():
        by_status[status] += 1
        sums[status] += amount
        null_or_empty += k in null_keys or md5 == empty_hash
    status, amount, md5 = oracle[1]
    return {
        "A1": [{"status": s, "orders": by_status[s]} for s in sorted(by_status)],
        "A2": [{"status": s, "cents": sums[s]} for s in sorted(sums)],
        "A3": [{"id": 1, "status": status, "amount_cents": amount, "items_md5": None if 1 in null_keys else md5}],
        "A4": [{"null_or_empty": null_or_empty}],
    }


def matches(result, *, items=True):
    counts = ("duplicate_rows", "missing_keys", "extra_keys", "wrong_non_toast")
    return not any(result[field] for field in counts) and (not items or result["wrong_items"] == 0)


def scope_and_seed_selector(ch, anchor, packet):
    scope_rows = ch.rows(f"SELECT DISTINCT capture_epoch,generation,logical_table_id FROM {HISTORY}")
    check(len(scope_rows) == 1, "expected exactly one physical history scope")
    scope = scope_rows[0]
    check(scope["generation"] == anchor["generation"], "history generation differs from anchor")
    epoch = scope["capture_epoch"]
    generation = scope["generation"]
    predicate = f"capture_epoch={epoch} AND generation={generation}"
    selector = "boring_cdc.generation_selectors_v1"
    check(int(ch.ch_scalar(f"SELECT count() FROM {selector}")) == 0, "selector exists before fixture insert")
    candidate = digest({"fixture": "article4", "epoch": epoch, "generation": generation})
    ch.ch(f"INSERT INTO {selector} VALUES ({epoch},1,{generation},"
          f"'{anchor['table_set_fingerprint']}','{digest(anchor['anchor_id'])}','{candidate}')")
    sql = {
        "Required preflight, selector conflicts": "SELECT count() FROM boring_cdc.selector_conflicts_v1",
        "Required preflight, event identity conflicts": "SELECT count() FROM boring_cdc.event_identity_conflicts_v1",
        "Live generation": "SELECT capture_epoch,generation FROM boring_cdc.live_generation_v1",
    }
    packet.sql.update(sql)
    counts = [int(ch.ch_scalar(sql[name])) for name in list(sql)[:2]]
    packet.obs["conflicts"] = dict(zip(("selector_conflicts", "event_identity_conflicts"), counts))
    packet.obs["gates"]["conflict_preflights"] = counts == [0, 0]
    check(counts == [0, 0], "ClickHouse conflict preflight failed")
    live = ch.rows(sql["Live generation"])
    packet.obs["gates"]["one_live_generation"] = live == [{"capture_epoch": epoch, "generation": generation}]
    check(packet.obs["gates"]["one_live_generation"], "expected exactly one live generation")
    packet.sql["S0 (unmodified, also the SQL input for S3)"] = CANONICAL_SQL
    packet.obs["scope"] = scope
    return scope, predicate


def history_rows(ch, predicate):
    return ch.iter_rows(f"""
SELECT * FROM {HISTORY}
WHERE {predicate}
ORDER BY {SOURCE_ORDER}
SETTINGS output_format_json_named_tuples_as_objects=0, max_bytes_before_external_sort=268435456
""")


def toast_proof(named_history, oracle, keys, packet):
    proofs = {}
    gates = packet.obs["gates"]
    gates["global_unchanged_toast"] = packet.obs["unchanged_toast_cells"] > 0
    check(gates["global_unchanged_toast"], "history has zero unchanged-TOAST cells")
    for k, (expected_patches, edited) in keys.items():
        explicit = []
        patches = []
        for row in named_history[k]:
            cell = next((c for c in row["columns"] if c[0] == 3), None)
            if cell is None:
                continue
            if cell[1] == "explicit_value":
                explicit.append((row, cell))
            elif cell[1] == "unchanged_toast" and explicit:
                patches.append((explicit[-1], row))
        oracle_hash = oracle[k][2]
        reconstructed = None
        if patches:
            (before, cell), patch = patches[-1]
            reconstructed = items_hash(cell_value(cell))
            packet.sample(f"toast-key-{k}", {"before": before, "patch": patch, "postgres_items_md5": oracle_hash,
                                           "reconstructed_items_md5": reconstructed})
        matched = (len(patches) == expected_patches and len(explicit) >= (2 if edited else 1)
                   and reconstructed == oracle_hash and (not edited or before["operation"] == "update"))
        proofs[str(k)] = {"explicit_predecessors": len(explicit), "patches_with_predecessor": len(patches),
                          "expected_patches": expected_patches, "edited_then_patched": edited,
                          "postgres_md5": oracle_hash, "reconstructed_md5": reconstructed, "pass": matched}
    packet.obs["toast_keys"] = proofs
    gates["named_toast_keys"] = all(proof["pass"] for proof in proofs.values())
    check(gates["named_toast_keys"], "named-key TOAST proof failed")


def create_controls(ch, packet):
    ch.ch("CREATE DATABASE bench")
    for table in (FULL, NAIVE):
        ddl = f"""CREATE TABLE {table}
(id Int64, status String, amount_cents Int64, items Nullable(String), version UInt64, is_deleted UInt8)
ENGINE=ReplacingMergeTree(version,is_deleted) ORDER BY id
SETTINGS fsync_after_insert=1,fsync_part_directory=1"""
        packet.sql[f"Control fixture {table}"] = ddl
        ch.ch(ddl)


def stage_controls(db, history):
    page_size = db.execute("PRAGMA page_size").fetchone()[0]
    db.execute(f"PRAGMA max_page_count={SPOOL_BUDGET // page_size}")
    db.executescript("""
PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
CREATE TABLE previous_items (id INTEGER PRIMARY KEY, items TEXT);
CREATE TABLE batches (batch TEXT PRIMARY KEY, origin INTEGER, first_rank INTEGER);
CREATE TABLE spool (batch TEXT, rank INTEGER, full BLOB, naive BLOB, PRIMARY KEY (batch, rank));
CREATE TABLE visible (signature BLOB PRIMARY KEY);
""")
    seen = set()
    physical_rows = 0
    for row in history:
        physical_rows += 1
        event = row["connector_event_id"]
        if event in seen:
            continue
        seen.add(event)
        k = key(row)
        deleted = row["mutation_kind"] == "delete"
        explicit = {FIELDS[c[0]]: cell_value(c) for c in row["columns"] if c[1] != "unchanged_toast"}
        check(explicit.get("id", k) == k, "history cell id differs from key")
        base = {"id": k, "status": "", "amount_cents": 0, "items": None,
                "version": len(seen), "is_deleted": int(deleted)}
        naive = base if deleted else {**base, **explicit}
        full = naive
        if deleted:
            db.execute("DELETE FROM previous_items WHERE id=?", (k,))
        elif "items" in explicit:
            db.execute("INSERT OR REPLACE INTO previous_items VALUES (?,?)", (k, explicit["items"]))
        else:
            previous = db.execute("SELECT items FROM previous_items WHERE id=?", (k,)).fetchone()
            check(previous is not None, "control row lacks explicit TOAST predecessor")
            full = {**naive, "items": previous[0]}
        if not deleted:
            db.execute("INSERT OR IGNORE INTO visible VALUES (?)", (
                row_signature(k, full["status"], full["amount_cents"], items_hash(full["items"])),
            ))
        batch = row["batch_id"]
        db.execute("INSERT OR IGNORE INTO batches VALUES (?,?,?)", (batch, row["origin_rank"], len(seen)))
        db.execute("INSERT INTO spool VALUES (?,?,?,?)", (batch, len(seen), *[
            (json.dumps(values, separators=(",", ":")) + "\n").encode() for values in (full, naive)
        ]))
    db.commit()
    return {"unique_events": len(seen), "history_replays_dropped": physical_rows - len(seen),
            "nonempty_batches_per_control": db.execute("SELECT count(*) FROM batches").fetchone()[0]}


def replay_controls(ch, db, origin):
    batches = db.execute("SELECT batch FROM batches WHERE origin=? ORDER BY first_rank", (origin,))
    for (batch,) in batches:
        for column, table in (("full", FULL), ("naive", NAIVE)):
            with tempfile.TemporaryFile(dir=ch.work) as body:
                for (line,) in db.execute(f"SELECT {column} FROM spool WHERE batch=? ORDER BY rank", (batch,)):
                    body.write(line)
                body.seek(0)
                ch.ch(f"INSERT INTO {table} FORMAT JSONEachRow", data=body)

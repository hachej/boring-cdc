"""Canonical decoding, control replay, and query comparisons."""

import base64
import collections
import hashlib
import json

from article4_fixture import CANONICAL, HISTORY, REPO, check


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


def canonical(ch, scope, query_id=None):
    params = {"param_capture_epoch": scope["capture_epoch"], "param_logical_table_id": scope["logical_table_id"]}
    return ch.rows(CANONICAL_SQL, params=params, runtime=True, query_id=query_id)


def s3_rows(ch, scope, query_id=None):
    return [decoded(row) for row in canonical(ch, scope, query_id)]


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


def items_hash(value):
    return None if value is None else hashlib.md5(value.encode(), usedforsecurity=False).hexdigest()


def compare(rows, oracle, deleted):
    counts = collections.Counter(row["id"] for row in rows)
    actual = []
    non_toast = wrong_items = 0
    for row in rows:
        k = row["id"]
        value = row["status"], row["amount_cents"], items_hash(row["items"])
        actual.append((k, *value))
        if k in oracle:
            non_toast += value[:2] != oracle[k][:2]
            wrong_items += value[2] != oracle[k][2]
    return {
        "rows": len(rows), "distinct_keys": len(counts), "duplicate_rows": len(rows) - len(counts),
        "deleted_rows": sum(counts[k] for k in deleted), "missing_keys": len(oracle.keys() - counts.keys()),
        "extra_keys": len(counts.keys() - oracle.keys()), "wrong_non_toast": non_toast,
        "wrong_items": wrong_items, "null_items": sum(row["items"] is None for row in rows),
        "empty_items": sum(row["items"] == "" for row in rows),
        "state_sha256": digest(sorted(actual, key=lambda row: (row[0], row[1], row[2], row[3] or ""))),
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
    return ch.rows(f"""
SELECT * FROM {HISTORY}
WHERE {predicate}
ORDER BY {SOURCE_ORDER} SETTINGS output_format_json_named_tuples_as_objects=0
""")


def toast_proof(history, oracle, state, keys, packet):
    proofs = {}
    packet.obs["unchanged_toast_cells"] = sum(
        c[1] == "unchanged_toast" for row in history for c in row["columns"]
    )
    packet.obs["gates"]["global_unchanged_toast"] = packet.obs["unchanged_toast_cells"] > 0
    check(packet.obs["gates"]["global_unchanged_toast"], "history has zero unchanged-TOAST cells")
    final_rows = {row["id"]: row for row in state}
    for k, (expected_patches, edited) in keys.items():
        explicit = []
        patches = []
        predecessor = None
        for row in history:
            if key(row) != k:
                continue
            cell = next((c for c in row["columns"] if c[0] == 3), None)
            if cell is None:
                continue
            if cell[1] == "explicit_value":
                predecessor = row
                explicit.append(row)
            elif cell[1] == "unchanged_toast" and predecessor is not None:
                patches.append((predecessor, row))
        reconstructed = items_hash(final_rows[k]["items"])
        oracle_hash = oracle[k][2]
        matched = len(patches) == expected_patches and len(explicit) >= (2 if edited else 1) and reconstructed == oracle_hash
        if patches:
            matched &= items_hash(cell_value(next(c for c in patches[-1][0]["columns"] if c[0] == 3))) == oracle_hash
        if edited and patches:
            matched &= patches[-1][0]["operation"] == "update"
        proofs[str(k)] = {"explicit_predecessors": len(explicit), "patches_with_predecessor": len(patches),
                          "expected_patches": expected_patches, "edited_then_patched": edited, "postgres_md5": oracle_hash,
                          "reconstructed_md5": reconstructed, "pass": matched}
        if patches:
            packet.sample(f"toast-key-{k}", {"before": patches[-1][0], "patch": patches[-1][1],
                                          "decoded_result": final_rows[k], "postgres_items_md5": oracle_hash})
    packet.obs["toast_keys"] = proofs
    packet.obs["gates"]["named_toast_keys"] = all(proof["pass"] for proof in proofs.values())
    check(packet.obs["gates"]["named_toast_keys"], "named-key TOAST proof failed")


def create_controls(ch, packet):
    ch.ch("CREATE DATABASE bench")
    for table in (FULL, NAIVE):
        ddl = f"""CREATE TABLE {table}
(id Int64, status String, amount_cents Int64, items Nullable(String), version UInt64, is_deleted UInt8)
ENGINE=ReplacingMergeTree(version,is_deleted) ORDER BY id
SETTINGS fsync_after_insert=1,fsync_part_directory=1"""
        packet.sql[f"Control fixture {table}"] = ddl
        ch.ch(ddl)
        ch.ch(f"SYSTEM STOP MERGES {table}")


def replay_controls(ch, history):
    seen = set()
    explicit = {}
    batches = collections.defaultdict(lambda: ([], []))
    for row in history:
        event = row["connector_event_id"]
        if event in seen:
            continue
        seen.add(event)
        k = key(row)
        deleted = row["mutation_kind"] == "delete"
        explicit_values = {FIELDS[c[0]]: cell_value(c) for c in row["columns"]
                           if c[1] != "unchanged_toast"}
        check(explicit_values.get("id", k) == k, "history cell id differs from key")
        for control, target in zip(("full", "naive"), batches[row["batch_id"]]):
            values = {**(explicit.get(k, {}) if control == "full" else {}), **explicit_values}
            if deleted:
                values = {"status": "", "amount_cents": 0, "items": None}
            target.append({**values, "id": k, "version": len(seen), "is_deleted": int(deleted)})
        if deleted:
            explicit.pop(k, None)
        else:
            explicit[k] = {**explicit.get(k, {}), **explicit_values}
    for full, naive in batches.values():
        for table, rows in ((FULL, full), (NAIVE, naive)):
            ch.ch(f"INSERT INTO {table} FORMAT JSONEachRow\n" +
                  "\n".join(json.dumps(row, separators=(",", ":")) for row in rows))
    return {"unique_events": len(seen), "history_replays_dropped": len(history) - len(seen),
            "nonempty_batches_per_control": len(batches)}

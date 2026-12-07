//! Experimental typed ClickHouse views outside the product contract.

use crate::m1_config::Table;
use crate::m1_source_identity::{Fingerprint, LogicalTableIdentity, RelationSchemaVersion};
use crate::m4_clickhouse_schema::current_state_query;
use rusqlite::{Connection, OpenFlags};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub struct CaptureSchema {
    epoch: u64,
    system_identifier: u64,
    database_oid: u32,
    relations: Vec<StoredRelation>,
}

struct StoredRelation {
    id: String,
    fingerprint: String,
    checksum: String,
    bytes: Vec<u8>,
}

/// Read the current epoch and its recorded relation versions in one read-only SQLite snapshot.
pub fn read_capture_schema(path: &Path) -> Result<CaptureSchema, String> {
    let sqlite_error = |error| format!("cannot read capture schema: {error}");
    let mut connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(sqlite_error)?;
    let snapshot = connection.transaction().map_err(sqlite_error)?;
    let mut source = snapshot
        .prepare("SELECT capture_epoch,source_system_id,database_id FROM source_state")
        .map_err(sqlite_error)?;
    let (epoch, system_identifier, database_oid): (String, String, String) = source
        .query_one([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .map_err(|error| format!("expected one initialized capture epoch: {error}"))?;
    let mut statement = snapshot
        .prepare(
            "SELECT relation_id,schema_fingerprint,schema_checksum,canonical_schema
             FROM relation_schemas WHERE capture_epoch=?1",
        )
        .map_err(sqlite_error)?;
    let relations = statement
        .query_map([&epoch], |row| {
            Ok(StoredRelation {
                id: row.get(0)?,
                fingerprint: row.get(1)?,
                checksum: row.get(2)?,
                bytes: row.get(3)?,
            })
        })
        .map_err(sqlite_error)?
        .collect::<Result<_, _>>()
        .map_err(sqlite_error)?;
    let positive_u64 = |s: &str| s.parse::<u64>().ok().filter(|n| *n > 0);
    Ok(CaptureSchema {
        epoch: positive_u64(&epoch).ok_or("invalid capture epoch")?,
        system_identifier: positive_u64(&system_identifier).ok_or("invalid source system ID")?,
        database_oid: database_oid
            .parse::<u32>()
            .ok()
            .filter(|oid| *oid > 0)
            .ok_or("invalid source database OID")?,
        relations,
    })
}

#[derive(Clone, Copy)]
enum Scalar {
    Int64,
    Int16,
    Int32,
    Text,
    Varchar,
    Bool,
}

impl Scalar {
    fn from_contract(ty: &str) -> Option<Self> {
        Some(match ty {
            "int8" => Self::Int64,
            "int2" => Self::Int16,
            "int4" => Self::Int32,
            "text" => Self::Text,
            "varchar" => Self::Varchar,
            "bool" => Self::Bool,
            _ => return None,
        })
    }

    fn oid(self) -> u32 {
        match self {
            Self::Int64 => 20,
            Self::Int16 => 21,
            Self::Int32 => 23,
            Self::Text => 25,
            Self::Varchar => 1043,
            Self::Bool => 16,
        }
    }

    fn clickhouse_type(self) -> &'static str {
        match self {
            Self::Int64 => "Int64",
            Self::Int16 => "Int16",
            Self::Int32 => "Int32",
            Self::Text | Self::Varchar => "String",
            Self::Bool => "Bool",
        }
    }

    fn decode(self, base64: &str) -> String {
        let bytes = format!("base64URLDecode({base64})");
        match self {
            Self::Int64 | Self::Int16 | Self::Int32 => {
                format!("reinterpretAs{}(reverse({bytes}))", self.clickhouse_type())
            }
            Self::Text | Self::Varchar => bytes,
            Self::Bool => format!("CAST(reinterpretAsUInt8({bytes}) AS Bool)"),
        }
    }
}

/// Generate experimental DDL outside the product contract. The caller supplies the configured
/// tables and their captured schema. Apply the result in an existing `bench` database.
/// Regenerate for a new epoch. Multiple schema versions in the epoch require review.
pub fn generate_current_views(tables: &[Table], capture: &CaptureSchema) -> Result<String, String> {
    if tables.is_empty() {
        return Err("no configured tables".into());
    }
    let mut view_names = BTreeSet::new();
    let mut views = Vec::new();
    for table in tables {
        let relation_name = &table.source_relation;
        let (namespace, name) = relation_name
            .split_once('.')
            .filter(|(namespace, name)| {
                !namespace.is_empty() && !name.is_empty() && !name.contains('.')
            })
            .ok_or_else(|| {
                format!("expected a schema-qualified source relation: {relation_name}")
            })?;
        let view_name = format!("{name}_current");
        if !view_names.insert(view_name.clone()) {
            return Err(format!("duplicate bench view name: {view_name}"));
        }
        if table.relation_contract.is_empty() {
            return Err(format!("missing relation contract for {relation_name}"));
        }
        let mut types = table
            .relation_contract
            .iter()
            .map(|(column, spec)| {
                let (ty, nullable) = match spec.split_once(':') {
                    Some((ty, "nullable")) => (ty, true),
                    Some((ty, "not-null")) => (ty, false),
                    _ => {
                        return Err(format!(
                            "invalid relation contract for {relation_name}.{column}"
                        ));
                    }
                };
                let scalar = Scalar::from_contract(ty).ok_or_else(|| {
                    format!("unsupported PostgreSQL type {ty} for {relation_name}.{column}")
                })?;
                Ok((column.as_str(), (scalar, nullable)))
            })
            .collect::<Result<BTreeMap<_, _>, String>>()?;

        let logical_table = LogicalTableIdentity::for_database(
            capture.system_identifier,
            capture.database_oid,
            namespace,
            name,
        );
        let logical_fingerprint = logical_table.fingerprint();
        let logical_bytes = logical_fingerprint.bytes();
        let mut schemas = capture
            .relations
            .iter()
            .filter(|schema| schema.bytes.get(8..40) == Some(logical_bytes.as_slice()));
        let schema = schemas.next().ok_or_else(|| {
            format!(
                "no captured schema for {relation_name} in epoch {}",
                capture.epoch
            )
        })?;
        if schemas.next().is_some() {
            return Err(format!(
                "ambiguous captured schema for {relation_name} in epoch {}",
                capture.epoch
            ));
        }

        let id = schema
            .id
            .parse()
            .map_err(|_| format!("invalid captured relation ID for {relation_name}"))?;
        let mut columns = Vec::new();
        let version = RelationSchemaVersion::derive_with_columns(
            logical_table,
            id,
            &schema.bytes,
            |column| columns.push(column),
        )
        .map_err(|error| format!("invalid captured schema for {relation_name}: {error:?}"))?;
        if Some(version.fingerprint()) != Fingerprint::from_lower_hex(&schema.fingerprint)
            || Some(Fingerprint::digest(&schema.bytes))
                != Fingerprint::from_lower_hex(&schema.checksum)
        {
            return Err(format!(
                "invalid captured schema fingerprint for {relation_name}"
            ));
        }
        let column_oids = columns
            .iter()
            .map(|column| column.type_oid)
            .collect::<Vec<_>>();
        let mut selections = Vec::new();
        let mut aliases = Vec::new();
        for (index, column) in columns.into_iter().enumerate() {
            let mismatch = || {
                format!(
                    "relation contract differs from the captured schema for {relation_name}.{}",
                    column.name
                )
            };
            let (scalar, nullable) = types.remove(column.name).ok_or_else(mismatch)?;
            let ordinal = column.ordinal;
            if scalar.oid() != column.type_oid
                || nullable != column.nullable
                || usize::try_from(ordinal) != Ok(index)
            {
                return Err(mismatch());
            }
            let cell = format!("c{ordinal}");
            selections.push(format!(
                "arrayFirst(cell -> cell.1 = {ordinal}, current.explicit_cells) AS {cell}"
            ));
            let decoded = scalar.decode(&format!("cells.{cell}.5"));
            let cast = scalar.clickhouse_type();
            let cast = if nullable {
                format!("Nullable({cast})")
            } else {
                cast.to_owned()
            };
            aliases.push(format!(
                "CAST(if(cells.{cell}.2 = 'explicit_value', {decoded}, NULL) AS {cast}) AS {}",
                quote_identifier(column.name)
            ));
        }
        if let Some(column) = types.keys().next() {
            return Err(format!(
                "relation contract differs from the captured schema for {relation_name}.{column}"
            ));
        }

        let query = guarded_query(
            capture.epoch,
            logical_fingerprint,
            version.fingerprint(),
            &column_oids,
        )?;
        views.push(format!(
            "CREATE VIEW bench.{} AS\nSELECT\n    {}\nFROM (\n    SELECT\n        {}\n    FROM (\n{query}\n    ) AS current\n) AS cells;\n",
            quote_identifier(&view_name),
            aliases.join(",\n    "),
            selections.join(",\n        "),
        ));
    }
    Ok(views.join("\n"))
}

fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

fn guarded_query(
    epoch: u64,
    table: Fingerprint,
    schema: Fingerprint,
    column_oids: &[u32],
) -> Result<String, String> {
    let table = lower_hex(table);
    let schema = lower_hex(schema);
    let oids = column_oids
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let column_count = column_oids.len();
    let history_guard = format!(
        "throwIf((
            SELECT count() FROM boring_cdc.event_history_v1
            WHERE capture_epoch=toUInt64({epoch})
              AND generation=(SELECT generation FROM selected)
              AND logical_table_id=toFixedString('{table}', 64)
              AND (relation_schema_fingerprint!='{schema}' OR arrayExists(
                  cell -> cell.1>={column_count} OR if(
                      cell.2='explicit_value',
                      cell.3!=arrayElement([{oids}], toUInt64(cell.1)+1)
                      OR multiIf(
                          cell.3=16, tryBase64URLDecode(cell.5) NOT IN (unhex('00'), unhex('01')),
                          cell.3 IN (20, 21, 23), length(tryBase64URLDecode(cell.5))!=transform(cell.3, [20, 21, 23], [8, 2, 4], 0),
                          false
                      ),
                      cell.3!=0 OR cell.4!=0 OR notEmpty(cell.5)
                  ), columns
              ))
        )>0 OR "
    );
    let query = current_state_query().trim().trim_end_matches(';');
    let query = query
        .strip_suffix(" ORDER BY canonical_key")
        .ok_or("canonical query final order clause changed")?;
    let mut query = query
        .replace("{capture_epoch:UInt64}", &format!("toUInt64({epoch})"))
        .replace(
            "{logical_table_id:FixedString(64)}",
            &format!("toFixedString('{table}', 64)"),
        );
    // A scalar predicate keeps integrity checks independent of column pruning and point filters.
    for (from, to) in [
        (" CROSS JOIN guard", String::new()),
        (
            "WHERE latest_mutation.1",
            "WHERE (SELECT ok FROM guard)=0 AND latest_mutation.1".into(),
        ),
        ("throwIf(", history_guard),
    ] {
        if query.matches(from).count() != 1 {
            return Err(format!("canonical query clause changed: {from}"));
        }
        query = query.replace(from, &to);
    }
    Ok(query)
}

fn lower_hex(fingerprint: Fingerprint) -> String {
    fingerprint
        .bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::m1_decoder::{Column, Relation, TupleValue};
    use crate::m1_ordering::ColumnState;
    use crate::m2_pg_value::{canonical_columns, canonical_scalar};
    use crate::m2_relation_contract::{PhysicalColumn, RelationCatalogContract, ReplicaMode};
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    const COLUMNS: [(&str, &str, u32); 7] = [
        ("id", "int8", 20),
        ("amount_cents", "int8", 20),
        ("small", "int2", 21),
        ("medium", "int4", 23),
        ("items", "text", 25),
        ("label", "varchar", 1043),
        ("paid", "bool", 16),
    ];

    fn fixture(name: &str) -> (Table, StoredRelation) {
        let logical_table = LogicalTableIdentity::for_database(2, 3, "public", name);
        let catalog = RelationCatalogContract {
            logical_table,
            relation_id: 42,
            columns: COLUMNS
                .iter()
                .enumerate()
                .map(|(index, (name, _, oid))| PhysicalColumn {
                    attnum: (index + 1) as i16,
                    logical_ordinal: Some(index as u32),
                    name: (*name).into(),
                    dropped: false,
                    type_oid: *oid,
                    typmod: -1,
                    collation_oid: 0,
                    nullable: index != 0,
                    default_expression_hash: None,
                    generated_expression_hash: None,
                    identity_expression_hash: None,
                })
                .collect(),
            replica_mode: ReplicaMode::Default,
            replica_index_definition_hash: None,
            effective_key_definition_hash: None,
            partition_root_logical_table_id: None,
            partition_routing_definition_hash: None,
            partition_key_hash: None,
            partition_bounds_hash: None,
            publication_action_bits: 7,
            publication_member: true,
            publication_row_filter_hash: None,
            publication_column_projection_hash: None,
        };
        let bytes = catalog.encode().unwrap();
        let fingerprint = RelationSchemaVersion::derive(logical_table, 42, &bytes)
            .unwrap()
            .fingerprint();
        let relation = StoredRelation {
            id: "42".into(),
            fingerprint: lower_hex(fingerprint),
            checksum: lower_hex(Fingerprint::digest(&bytes)),
            bytes,
        };
        let table = Table {
            logical_id: name.into(),
            source_relation: format!("public.{name}"),
            replica_key: vec!["id".into()],
            key_type_policy: "canonical-v1".into(),
            relation_contract: COLUMNS
                .iter()
                .enumerate()
                .map(|(index, (name, ty, _))| {
                    let constraint = if index == 0 { "not-null" } else { "nullable" };
                    ((*name).into(), format!("{ty}:{constraint}"))
                })
                .collect(),
        };
        (table, relation)
    }

    fn capture(relations: Vec<StoredRelation>) -> CaptureSchema {
        CaptureSchema {
            epoch: 1,
            system_identifier: 2,
            database_oid: 3,
            relations,
        }
    }

    #[test]
    fn generates_each_view_with_capture_ordinals_and_postgres_types() {
        let (orders, order_schema) = fixture("orders");
        let (accounts, account_schema) = fixture("accounts");
        let sql = generate_current_views(
            &[orders, accounts],
            &capture(vec![order_schema, account_schema]),
        )
        .unwrap();
        assert_eq!(sql.matches("CREATE VIEW bench.").count(), 2);
        assert!(sql.contains("CREATE VIEW bench.`orders_current` AS"));
        assert!(sql.contains("CREATE VIEW bench.`accounts_current` AS"));
        for (index, ((name, _, _), ch_type)) in COLUMNS
            .iter()
            .zip([
                "Int64", "Int64", "Int16", "Int32", "String", "String", "Bool",
            ])
            .enumerate()
        {
            assert!(sql.contains(&format!(
                "cell.1 = {index}, current.explicit_cells) AS c{index}"
            )));
            let expression = match ch_type {
                "Bool" => {
                    format!("CAST(reinterpretAsUInt8(base64URLDecode(cells.c{index}.5)) AS Bool)")
                }
                "String" => format!("base64URLDecode(cells.c{index}.5)"),
                integer => {
                    format!("reinterpretAs{integer}(reverse(base64URLDecode(cells.c{index}.5)))")
                }
            };
            let output_type = if index == 0 {
                ch_type.to_owned()
            } else {
                format!("Nullable({ch_type})")
            };
            assert!(sql.contains(&format!(
                "CAST(if(cells.c{index}.2 = 'explicit_value', {expression}, NULL) AS {output_type}) AS `{name}`"
            )));
        }
        assert!(sql.contains("WHERE (SELECT ok FROM guard)=0"));
        assert!(sql.contains("cell.3!=arrayElement([20,20,21,23,25,1043,16]"));
        assert!(!sql.contains("{capture_epoch:"));
        assert!(!sql.contains("{logical_table_id:"));
    }

    #[test]
    fn decoder_inputs_match_canonical_scalar_bytes() {
        for (oid, wire, expected) in [
            (20, "-4321", "________7x8"),
            (21, "-32768", "gAA"),
            (23, "-2147483648", "gAAAAA"),
            (25, "é", "w6k"),
            (25, "", ""),
            (1043, "漢字", "5ryi5a2X"),
            (1043, "", ""),
            (16, "t", "AQ"),
            (16, "f", "AA"),
        ] {
            let value = canonical_scalar(oid, -1, wire.as_bytes()).unwrap();
            assert_eq!(URL_SAFE_NO_PAD.encode(value.bytes), expected);
        }
        let relation = Relation {
            id: 42,
            namespace: "public".into(),
            name: "orders".into(),
            replica_identity: b'd',
            columns: COLUMNS
                .iter()
                .map(|(name, _, oid)| Column {
                    key: *name == "id",
                    name: (*name).into(),
                    type_oid: *oid,
                    type_modifier: -1,
                })
                .collect(),
        };
        let nulls = vec![TupleValue::Null; COLUMNS.len()];
        assert_eq!(
            canonical_columns(&relation, &nulls).unwrap(),
            vec![ColumnState::Null; COLUMNS.len()]
        );
    }

    #[test]
    fn refuses_unsupported_missing_and_ambiguous_contracts() {
        for unsupported in ["numeric", "uuid", "int8[]"] {
            let (mut table, schema) = fixture("orders");
            table
                .relation_contract
                .insert("small".into(), format!("{unsupported}:nullable"));
            let error = generate_current_views(&[table], &capture(vec![schema])).unwrap_err();
            assert_eq!(
                error,
                format!("unsupported PostgreSQL type {unsupported} for public.orders.small")
            );
        }

        let (mut table, schema) = fixture("orders");
        table.relation_contract.clear();
        assert!(
            generate_current_views(&[table], &capture(vec![schema]))
                .unwrap_err()
                .contains("missing relation contract")
        );

        let (table, schema) = fixture("orders");
        let (_, duplicate) = fixture("orders");
        assert!(
            generate_current_views(&[table], &capture(vec![schema, duplicate]))
                .unwrap_err()
                .contains("ambiguous captured schema")
        );

        let (table, mut schema) = fixture("orders");
        schema.fingerprint = "0".repeat(64);
        assert!(
            generate_current_views(&[table], &capture(vec![schema]))
                .unwrap_err()
                .contains("invalid captured schema fingerprint")
        );
    }
}

//! Live multi-dialect database schema introspection (`tables`, `columns`, `indexes`, `foreign_keys`, `views`, `types`).

use crate::query::TableRef;
use crate::query::fluent::QueryTarget;
use crate::{DbError, Dialect, ErrorKind, QueryOptions, Row, RowLimit, Value};

use super::blueprint::{
    IndexRef, IntoColumns, IntoIndexName, IntoSchemaTable, ReferentialAction, validate_table_ref,
};
use super::sqlite::quote_sqlite_ident;

/// Table metadata returned by schema introspection.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct TableInfo {
    /// Table name.
    pub name: String,
    /// Schema/namespace (`public` on PostgreSQL, database name on MySQL/MariaDB/ClickHouse, `dbo` on MSSQL, `main` on SQLite).
    pub schema: String,
}

/// Column metadata returned by schema introspection.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ColumnInfo {
    /// Column name.
    pub name: String,
    /// Database-reported column type string.
    pub type_name: String,
    /// Whether the column allows `NULL`.
    pub nullable: bool,
    /// Default SQL expression if present.
    pub default: Option<String>,
    /// Whether values are auto-generated (sequence / `AUTO_INCREMENT` / `IDENTITY`).
    pub auto_increment: bool,
    /// Optional column comment where supported.
    pub comment: Option<String>,
}

/// Index or primary key metadata returned by schema introspection.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct IndexInfo {
    /// Index or constraint name (`primary` on SQLite rowid primary keys).
    pub name: String,
    /// Indexed column names in key order.
    pub columns: Vec<String>,
    /// Whether the index enforces uniqueness.
    pub unique: bool,
    /// Whether the index is the table's primary key.
    pub primary: bool,
}

impl IndexInfo {
    pub(crate) fn matches(&self, target: &IndexRef) -> bool {
        match target {
            IndexRef::Name(name) => self.name.eq_ignore_ascii_case(name),
            IndexRef::Columns(cols) => {
                self.columns.len() == cols.len()
                    && self
                        .columns
                        .iter()
                        .zip(cols)
                        .all(|(a, b)| a.eq_ignore_ascii_case(b))
            }
        }
    }
}

/// View metadata returned by schema introspection.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ViewInfo {
    /// View name.
    pub name: String,
    /// Schema or database holding the view.
    pub schema: String,
    /// View SQL definition.
    pub definition: String,
}

/// Foreign key constraint metadata returned by schema introspection.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ForeignKeyInfo {
    /// Constraint name (`None` when unnamed/unreported by SQLite).
    pub name: Option<String>,
    /// Local referencing column names.
    pub columns: Vec<String>,
    /// Referenced schema or database.
    pub foreign_schema: String,
    /// Referenced table name.
    pub foreign_table: String,
    /// Referenced column names on [`Self::foreign_table`].
    pub foreign_columns: Vec<String>,
    /// Action on update of the referenced key.
    pub on_update: ReferentialAction,
    /// Action on deletion of the referenced row.
    pub on_delete: ReferentialAction,
}

/// PostgreSQL user-defined type metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct UserTypeInfo {
    /// Type name.
    pub name: String,
    /// Schema holding the type.
    pub schema: String,
    /// Classification of the user-defined type.
    pub kind: TypeKind,
}

/// Classification of a [`UserTypeInfo`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TypeKind {
    /// Base C/extension type.
    Base,
    /// Composite row type.
    Composite,
    /// Domain type.
    Domain,
    /// Enum type.
    Enum,
    /// Range type.
    Range,
    /// Multirange type.
    Multirange,
}

pub(super) fn list_tables_query(dialect: Dialect) -> (&'static str, QueryOptions) {
    let sql = match dialect {
        Dialect::Postgres => {
            "select c.relname as name, n.nspname as schema from pg_class c \
             join pg_namespace n on n.oid = c.relnamespace \
             where c.relkind in ('r', 'p') and n.nspname = any(current_schemas(false)) \
             order by n.nspname, c.relname"
        }
        Dialect::MySql | Dialect::MariaDb => {
            "select table_name as `name`, table_schema as `schema` from information_schema.tables \
             where table_schema = database() and table_type in ('BASE TABLE', 'SYSTEM VERSIONED') \
             order by table_name"
        }
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
            "select name, 'main' as schema from sqlite_master \
             where type = 'table' and name not like 'sqlite\\_%' escape '\\' \
             order by name"
        }
        Dialect::Mssql => {
            "select t.name as [name], s.name as [schema] \
             from sys.tables t join sys.schemas s on s.schema_id = t.schema_id \
             where t.is_ms_shipped = 0 order by s.name, t.name"
        }
        Dialect::ClickHouse => {
            "select name, database as schema from system.tables \
             where database = currentDatabase() and engine not like '%View%' \
             order by name"
        }
    };
    (sql, QueryOptions::new().limit(RowLimit::DEFAULT))
}

pub(super) fn parse_tables_rows(rows: &[Row]) -> Result<Vec<TableInfo>, DbError> {
    rows.iter()
        .map(|row| {
            Ok(TableInfo {
                name: read_text_named(row, "name")?,
                schema: read_text_named(row, "schema")?,
            })
        })
        .collect()
}

pub(crate) async fn list_tables(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
) -> Result<Vec<TableInfo>, DbError> {
    let (sql, opts) = list_tables_query(dialect);
    let rows = target.fetch_all(sql, opts).await?;
    parse_tables_rows(&rows)
}

pub(super) fn table_exists_query(
    dialect: Dialect,
    table_ref: &TableRef,
) -> Result<(String, QueryOptions), DbError> {
    validate_table_ref(table_ref)?;
    let opts = QueryOptions::new().limit(RowLimit::ONE);
    Ok(match dialect {
        Dialect::Postgres => (
            "select count(*) as cnt from pg_class where oid = to_regclass($1) and relkind in ('r', 'p')".to_owned(),
            opts.bind_text(pg_qualified(table_ref)),
        ),
        Dialect::MySql | Dialect::MariaDb => {
            if let Some(schema) = &table_ref.schema {
                (
                    "select count(*) as cnt from information_schema.tables \
                     where table_schema = ? and table_name = ? \
                     and table_type in ('BASE TABLE', 'SYSTEM VERSIONED')"
                        .to_owned(),
                    opts.bind_text(schema.as_str()).bind_text(table_ref.table.as_str()),
                )
            } else {
                (
                    "select count(*) as cnt from information_schema.tables \
                     where table_schema = database() and table_name = ? \
                     and table_type in ('BASE TABLE', 'SYSTEM VERSIONED')"
                        .to_owned(),
                    opts.bind_text(table_ref.table.as_str()),
                )
            }
        }
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
            let schema = sqlite_schema(table_ref);
            let master = format!("{}.sqlite_master", quote_sqlite_ident(schema));
            (
                format!(
                    "select count(*) as cnt from {master} where type = 'table' and name = ? collate nocase"
                ),
                opts.bind_text(table_ref.table.as_str()),
            )
        }
        Dialect::Mssql => {
            if let Some(schema) = &table_ref.schema {
                (
                    "select count(*) as cnt from sys.tables t join sys.schemas s on s.schema_id = t.schema_id \
                     where s.name = @P1 and t.name = @P2".to_owned(),
                    opts.bind_text(schema.as_str()).bind_text(table_ref.table.as_str()),
                )
            } else {
                (
                    "select count(*) as cnt from sys.tables t join sys.schemas s on s.schema_id = t.schema_id \
                     where s.name = schema_name() and t.name = @P1".to_owned(),
                    opts.bind_text(table_ref.table.as_str()),
                )
            }
        }
        Dialect::ClickHouse => {
            if let Some(schema) = &table_ref.schema {
                (
                    "select count(*) as cnt from system.tables \
                     where database = {p1:String} and name = {p2:String} and engine not like '%View%'".to_owned(),
                    opts.bind_text(schema.as_str()).bind_text(table_ref.table.as_str()),
                )
            } else {
                (
                    "select count(*) as cnt from system.tables \
                     where database = currentDatabase() and name = {p1:String} and engine not like '%View%'".to_owned(),
                    opts.bind_text(table_ref.table.as_str()),
                )
            }
        }
    })
}

pub(super) fn parse_table_exists_rows(rows: &[Row]) -> Result<bool, DbError> {
    let Some(row) = rows.first() else {
        return Ok(false);
    };
    Ok(read_i64_cell(row, 0)? > 0)
}

pub(crate) async fn table_exists(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
    table: impl IntoSchemaTable,
) -> Result<bool, DbError> {
    let table_ref = table.into_schema_table();
    let (sql, opts) = table_exists_query(dialect, &table_ref)?;
    let rows = target.fetch_all(&sql, opts).await?;
    parse_table_exists_rows(&rows)
}

pub(super) fn list_columns_query(
    dialect: Dialect,
    table_ref: &TableRef,
) -> Result<(String, QueryOptions), DbError> {
    validate_table_ref(table_ref)?;
    let opts = QueryOptions::new().limit(RowLimit::DEFAULT);
    Ok(match dialect {
        Dialect::Postgres => (
            "select a.attname as name, format_type(a.atttypid, a.atttypmod) as type_name, \
             (not a.attnotnull)::int as nullable, \
             case when a.attgenerated = '' then pg_get_expr(d.adbin, d.adrelid) end as default_value, \
             (a.attidentity <> '' or coalesce(pg_get_expr(d.adbin, d.adrelid) like 'nextval(%', false))::int as auto_increment, \
             col_description(a.attrelid, a.attnum) as comment \
             from pg_attribute a left join pg_attrdef d on d.adrelid = a.attrelid and d.adnum = a.attnum \
             where a.attrelid = to_regclass($1) and a.attnum > 0 and not a.attisdropped order by a.attnum"
                .to_owned(),
            opts.bind_text(pg_qualified(table_ref)),
        ),
        Dialect::MySql | Dialect::MariaDb => {
            let (schema_expr, bind_opts) = if let Some(schema) = &table_ref.schema {
                ("?", opts.bind_text(schema.as_str()).bind_text(table_ref.table.as_str()))
            } else {
                ("database()", opts.bind_text(table_ref.table.as_str()))
            };
            (
                format!(
                    "select column_name as `name`, column_type as `type_name`, (is_nullable = 'YES') as `nullable`, \
                     column_default as `default_value`, (extra like '%auto_increment%') as `auto_increment`, \
                     nullif(column_comment, '') as `comment` from information_schema.columns \
                     where table_schema = {schema_expr} and table_name = ? order by ordinal_position"
                ),
                bind_opts,
            )
        }
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
            let schema = sqlite_schema(table_ref);
            let master = format!("{}.sqlite_master", quote_sqlite_ident(schema));
            (
                format!(
                    "select name, type as type_name, (\"notnull\" = 0) as nullable, dflt_value as default_value, \
                     (pk = 1 and lower(type) = 'integer' and (select sql from {master} where type = 'table' \
                     and name = ?1 collate nocase) like '%autoincrement%') as auto_increment, null as comment \
                     from pragma_table_xinfo(?1, ?2) where hidden <> 1 order by cid"
                ),
                opts.bind_text(table_ref.table.as_str()).bind_text(schema),
            )
        }
        Dialect::Mssql => {
            let (schema_filter, bind_opts) = if let Some(schema) = &table_ref.schema {
                ("s.name = @P1 and t.name = @P2", opts.bind_text(schema.as_str()).bind_text(table_ref.table.as_str()))
            } else {
                ("s.name = schema_name() and t.name = @P1", opts.bind_text(table_ref.table.as_str()))
            };
            (
                format!(
                    "select c.name as [name], tp.name as [type_name], cast(c.is_nullable as int) as [nullable], \
                     dc.definition as [default_value], cast(c.is_identity as int) as [auto_increment], \
                     cast(ep.value as nvarchar(max)) as [comment] \
                     from sys.columns c \
                     join sys.tables t on t.object_id = c.object_id \
                     join sys.schemas s on s.schema_id = t.schema_id \
                     join sys.types tp on tp.user_type_id = c.user_type_id \
                     left join sys.default_constraints dc on dc.object_id = c.default_object_id \
                     left join sys.extended_properties ep on ep.major_id = c.object_id and ep.minor_id = c.column_id and ep.name = 'MS_Description' \
                     where {schema_filter} order by c.column_id"
                ),
                bind_opts,
            )
        }
        Dialect::ClickHouse => {
            let (db_filter, bind_opts) = if let Some(schema) = &table_ref.schema {
                ("database = {p1:String} and table = {p2:String}", opts.bind_text(schema.as_str()).bind_text(table_ref.table.as_str()))
            } else {
                ("database = currentDatabase() and table = {p1:String}", opts.bind_text(table_ref.table.as_str()))
            };
            (
                format!(
                    "select name, type as type_name, toInt64(startsWith(type, 'Nullable(')) as nullable, \
                     nullIf(default_expression, '') as default_value, toInt64(0) as auto_increment, \
                     nullIf(comment, '') as comment from system.columns where {db_filter} order by position"
                ),
                bind_opts,
            )
        }
    })
}

pub(super) fn parse_column_rows(
    dialect: Dialect,
    rows: &[Row],
) -> Result<Vec<ColumnInfo>, DbError> {
    rows.iter()
        .map(|row| parse_column_row(dialect, row))
        .collect()
}

pub(crate) async fn list_columns(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
    table: impl IntoSchemaTable,
) -> Result<Vec<ColumnInfo>, DbError> {
    let table_ref = table.into_schema_table();
    let (sql, opts) = list_columns_query(dialect, &table_ref)?;
    let rows = target.fetch_all(&sql, opts).await?;
    parse_column_rows(dialect, &rows)
}

pub(super) struct SqliteIndexQueries {
    pub(super) list_sql: String,
    pub(super) list_opts: QueryOptions,
    pub(super) pk_sql: String,
    pub(super) pk_opts: QueryOptions,
}

pub(super) enum IndexQueryPlan {
    Simple(String, Box<QueryOptions>),
    SqliteWithPkFallback(Box<SqliteIndexQueries>),
}

pub(super) fn list_indexes_query(
    dialect: Dialect,
    table_ref: &TableRef,
) -> Result<IndexQueryPlan, DbError> {
    validate_table_ref(table_ref)?;
    let opts = QueryOptions::new().limit(RowLimit::DEFAULT);
    Ok(match dialect {
        Dialect::Postgres => IndexQueryPlan::Simple(
            "select ic.relname as name, (select string_agg(a.attname, ',' order by k.position) \
             from unnest(i.indkey::int2[]) with ordinality as k(attnum, position) \
             join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum) as columns, \
             i.indisunique::int as is_unique, i.indisprimary::int as is_primary \
             from pg_index i join pg_class ic on ic.oid = i.indexrelid \
             where i.indrelid = to_regclass($1) order by ic.relname"
                .to_owned(),
            Box::new(opts.bind_text(pg_qualified(table_ref))),
        ),
        Dialect::MySql | Dialect::MariaDb => {
            let (schema_expr, bind_opts) = if let Some(schema) = &table_ref.schema {
                (
                    "?",
                    opts.bind_text(schema.as_str())
                        .bind_text(table_ref.table.as_str()),
                )
            } else {
                ("database()", opts.bind_text(table_ref.table.as_str()))
            };
            IndexQueryPlan::Simple(
                format!(
                    "select index_name as `name`, group_concat(column_name order by seq_in_index separator ',') as `columns`, \
                     (min(non_unique) = 0) as `is_unique`, (index_name = 'PRIMARY') as `is_primary` \
                     from information_schema.statistics where table_schema = {schema_expr} and table_name = ? \
                     group by index_name order by index_name"
                ),
                Box::new(bind_opts),
            )
        }
        Dialect::Mssql => {
            let (schema_filter, bind_opts) = if let Some(schema) = &table_ref.schema {
                (
                    "s.name = @P1 and t.name = @P2",
                    opts.bind_text(schema.as_str())
                        .bind_text(table_ref.table.as_str()),
                )
            } else {
                (
                    "s.name = schema_name() and t.name = @P1",
                    opts.bind_text(table_ref.table.as_str()),
                )
            };
            IndexQueryPlan::Simple(
                format!(
                    "select i.name as [name], string_agg(c.name, ',') within group (order by ic.key_ordinal) as [columns], \
                     cast(i.is_unique as int) as [is_unique], cast(i.is_primary_key as int) as [is_primary] \
                     from sys.indexes i \
                     join sys.tables t on t.object_id = i.object_id \
                     join sys.schemas s on s.schema_id = t.schema_id \
                     join sys.index_columns ic on ic.object_id = i.object_id and ic.index_id = i.index_id and ic.is_included_column = 0 \
                     join sys.columns c on c.object_id = ic.object_id and c.column_id = ic.column_id \
                     where {schema_filter} and i.name is not null \
                     group by i.name, i.is_unique, i.is_primary_key order by i.name"
                ),
                Box::new(bind_opts),
            )
        }
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
            let schema = sqlite_schema(table_ref);
            IndexQueryPlan::SqliteWithPkFallback(Box::new(SqliteIndexQueries {
                list_sql: "select l.name as name, (select group_concat(name, ',') from \
                     (select name from pragma_index_info(l.name, ?2) order by seqno)) as columns, \
                     l.\"unique\" as is_unique, (l.origin = 'pk') as is_primary \
                     from pragma_index_list(?1, ?2) l order by l.name"
                    .to_owned(),
                list_opts: opts.bind_text(table_ref.table.as_str()).bind_text(schema),
                pk_sql: "select name from pragma_table_xinfo(?, ?) where pk > 0 order by pk"
                    .to_owned(),
                pk_opts: QueryOptions::new()
                    .bind_text(table_ref.table.as_str())
                    .bind_text(schema)
                    .limit(RowLimit::DEFAULT),
            }))
        }
        Dialect::ClickHouse => return Err(DbError::new(ErrorKind::Unsupported)),
    })
}

pub(super) fn append_sqlite_pk_rows(
    list: &mut Vec<IndexInfo>,
    pk_rows: &[Row],
) -> Result<(), DbError> {
    if !pk_rows.is_empty() {
        let mut pk_cols = Vec::with_capacity(pk_rows.len());
        for r in pk_rows {
            pk_cols.push(read_text_named(r, "name")?);
        }
        list.push(IndexInfo {
            name: "primary".into(),
            columns: pk_cols,
            unique: true,
            primary: true,
        });
        list.sort_by(|a, b| a.name.cmp(&b.name));
    }
    Ok(())
}

pub(crate) async fn list_indexes(
    mut target: QueryTarget<'_, '_>,
    dialect: Dialect,
    table: impl IntoSchemaTable,
) -> Result<Vec<IndexInfo>, DbError> {
    let table_ref = table.into_schema_table();
    let list = match list_indexes_query(dialect, &table_ref)? {
        IndexQueryPlan::Simple(sql, opts) => {
            let rows = target.fetch_all_mut(&sql, *opts).await?;
            parse_index_rows(&rows)?
        }
        IndexQueryPlan::SqliteWithPkFallback(q) => {
            let rows = target.fetch_all_mut(&q.list_sql, q.list_opts).await?;
            let mut list = parse_index_rows(&rows)?;
            if !list.iter().any(|idx| idx.primary) {
                let pk_rows = target.fetch_all_mut(&q.pk_sql, q.pk_opts).await?;
                append_sqlite_pk_rows(&mut list, &pk_rows)?;
            }
            list
        }
    };
    Ok(list)
}

pub(super) fn list_foreign_keys_query(
    dialect: Dialect,
    table_ref: &TableRef,
) -> Result<(String, QueryOptions), DbError> {
    validate_table_ref(table_ref)?;
    let opts = QueryOptions::new().limit(RowLimit::DEFAULT);
    Ok(match dialect {
        Dialect::Postgres => (
            "select c.conname as name, string_agg(la.attname, ',' order by k.ord) as columns, \
             fn.nspname as foreign_schema, fc.relname as foreign_table, \
             string_agg(fa.attname, ',' order by k.ord) as foreign_columns, \
             c.confupdtype::text as on_update, c.confdeltype::text as on_delete \
             from pg_constraint c join pg_class fc on fc.oid = c.confrelid \
             join pg_namespace fn on fn.oid = fc.relnamespace \
             join lateral unnest(c.conkey) with ordinality as k(num, ord) on true \
             join pg_attribute la on la.attrelid = c.conrelid and la.attnum = k.num \
             join pg_attribute fa on fa.attrelid = c.confrelid and fa.attnum = c.confkey[k.ord] \
             where c.contype = 'f' and c.conrelid = to_regclass($1) \
             group by c.conname, fn.nspname, fc.relname, c.confupdtype, c.confdeltype order by c.conname"
                .to_owned(),
            opts.bind_text(pg_qualified(table_ref)),
        ),
        Dialect::MySql | Dialect::MariaDb => {
            let (schema_expr, bind_opts) = if let Some(schema) = &table_ref.schema {
                ("?", opts.bind_text(schema.as_str()).bind_text(table_ref.table.as_str()))
            } else {
                ("database()", opts.bind_text(table_ref.table.as_str()))
            };
            (
                format!(
                    "select kc.constraint_name as `name`, \
                     group_concat(kc.column_name order by kc.ordinal_position separator ',') as `columns`, \
                     kc.referenced_table_schema as `foreign_schema`, kc.referenced_table_name as `foreign_table`, \
                     group_concat(kc.referenced_column_name order by kc.ordinal_position separator ',') as `foreign_columns`, \
                     rc.update_rule as `on_update`, rc.delete_rule as `on_delete` \
                     from information_schema.key_column_usage kc \
                     join information_schema.referential_constraints rc \
                     on rc.constraint_schema = kc.constraint_schema and rc.constraint_name = kc.constraint_name \
                     where kc.table_schema = {schema_expr} and kc.table_name = ? \
                     and kc.referenced_table_name is not null \
                     group by kc.constraint_name, kc.referenced_table_schema, kc.referenced_table_name, \
                     rc.update_rule, rc.delete_rule order by kc.constraint_name"
                ),
                bind_opts,
            )
        }
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
            let schema = sqlite_schema(table_ref);
            (
                "select null as name, group_concat(\"from\", ',') as columns, ?2 as foreign_schema, \
                 \"table\" as foreign_table, group_concat(\"to\", ',') as foreign_columns, on_update, on_delete \
                 from (select * from pragma_foreign_key_list(?1, ?2) order by id desc, seq) \
                 group by id, \"table\", on_update, on_delete order by id desc"
                    .to_owned(),
                opts.bind_text(table_ref.table.as_str()).bind_text(schema),
            )
        }
        Dialect::Mssql => {
            let (schema_filter, bind_opts) = if let Some(schema) = &table_ref.schema {
                ("s.name = @P1 and t.name = @P2", opts.bind_text(schema.as_str()).bind_text(table_ref.table.as_str()))
            } else {
                ("s.name = schema_name() and t.name = @P1", opts.bind_text(table_ref.table.as_str()))
            };
            (
                format!(
                    "select fk.name as [name], string_agg(pc.name, ',') within group (order by fkc.constraint_column_id) as [columns], \
                     rs.name as [foreign_schema], rt.name as [foreign_table], \
                     string_agg(rc.name, ',') within group (order by fkc.constraint_column_id) as [foreign_columns], \
                     fk.update_referential_action_desc as [on_update], fk.delete_referential_action_desc as [on_delete] \
                     from sys.foreign_keys fk \
                     join sys.tables t on t.object_id = fk.parent_object_id \
                     join sys.schemas s on s.schema_id = t.schema_id \
                     join sys.tables rt on rt.object_id = fk.referenced_object_id \
                     join sys.schemas rs on rs.schema_id = rt.schema_id \
                     join sys.foreign_key_columns fkc on fkc.constraint_object_id = fk.object_id \
                     join sys.columns pc on pc.object_id = fkc.parent_object_id and pc.column_id = fkc.parent_column_id \
                     join sys.columns rc on rc.object_id = fkc.referenced_object_id and rc.column_id = fkc.referenced_column_id \
                     where {schema_filter} \
                     group by fk.name, rs.name, rt.name, fk.update_referential_action_desc, fk.delete_referential_action_desc \
                     order by fk.name"
                ),
                bind_opts,
            )
        }
        Dialect::ClickHouse => return Err(DbError::new(ErrorKind::Unsupported)),
    })
}

pub(super) fn parse_fk_rows(rows: &[Row]) -> Result<Vec<ForeignKeyInfo>, DbError> {
    rows.iter().map(parse_fk_row).collect()
}

pub(crate) async fn list_foreign_keys(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
    table: impl IntoSchemaTable,
) -> Result<Vec<ForeignKeyInfo>, DbError> {
    let table_ref = table.into_schema_table();
    let (sql, opts) = list_foreign_keys_query(dialect, &table_ref)?;
    let rows = target.fetch_all(&sql, opts).await?;
    parse_fk_rows(&rows)
}

pub(super) fn list_views_query(dialect: Dialect, schema: Option<&str>) -> (String, QueryOptions) {
    let opts = QueryOptions::new().limit(RowLimit::DEFAULT);
    match dialect {
        Dialect::Postgres => {
            if let Some(s) = schema {
                (
                    "select viewname as name, schemaname as schema, definition from pg_views \
                     where schemaname = $1 order by schemaname, viewname"
                        .to_owned(),
                    opts.bind_text(s),
                )
            } else {
                (
                    "select viewname as name, schemaname as schema, definition from pg_views \
                     where schemaname = any(current_schemas(false)) order by schemaname, viewname"
                        .to_owned(),
                    opts,
                )
            }
        }
        Dialect::MySql | Dialect::MariaDb => {
            if let Some(s) = schema {
                (
                    "select table_name as `name`, table_schema as `schema`, view_definition as `definition` \
                     from information_schema.views where table_schema = ? order by table_name"
                        .to_owned(),
                    opts.bind_text(s),
                )
            } else {
                (
                    "select table_name as `name`, table_schema as `schema`, view_definition as `definition` \
                     from information_schema.views where table_schema = database() order by table_name"
                        .to_owned(),
                    opts,
                )
            }
        }
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
            let s = schema.unwrap_or("main");
            let master = format!("{}.sqlite_master", quote_sqlite_ident(s));
            (
                format!(
                    "select name, ? as schema, sql as definition from {master} where type = 'view' order by name"
                ),
                opts.bind_text(s),
            )
        }
        Dialect::Mssql => {
            let (filter, bind_opts) = if let Some(s) = schema {
                ("s.name = @P1", opts.bind_text(s))
            } else {
                ("s.name = schema_name()", opts)
            };
            (
                format!(
                    "select v.name as [name], s.name as [schema], m.definition as [definition] \
                     from sys.views v join sys.schemas s on s.schema_id = v.schema_id \
                     left join sys.sql_modules m on m.object_id = v.object_id \
                     where {filter} order by s.name, v.name"
                ),
                bind_opts,
            )
        }
        Dialect::ClickHouse => {
            let (filter, bind_opts) = if let Some(s) = schema {
                ("database = {p1:String}", opts.bind_text(s))
            } else {
                ("database = currentDatabase()", opts)
            };
            (
                format!(
                    "select name, database as schema, create_table_query as definition \
                     from system.tables where {filter} and engine like '%View%' order by name"
                ),
                bind_opts,
            )
        }
    }
}

pub(super) fn parse_view_rows(rows: &[Row]) -> Result<Vec<ViewInfo>, DbError> {
    rows.iter()
        .map(|row| {
            Ok(ViewInfo {
                name: read_text_named(row, "name")?,
                schema: read_text_named(row, "schema")?,
                definition: read_opt_text_cell(row, "definition")?.unwrap_or_default(),
            })
        })
        .collect()
}

pub(crate) async fn list_views(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
    schema: Option<&str>,
) -> Result<Vec<ViewInfo>, DbError> {
    let (sql, opts) = list_views_query(dialect, schema);
    let rows = target.fetch_all(&sql, opts).await?;
    parse_view_rows(&rows)
}

pub(super) fn list_types_query(dialect: Dialect) -> Result<(&'static str, QueryOptions), DbError> {
    if dialect != Dialect::Postgres {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    Ok((
        "select t.typname as name, n.nspname as schema, t.typtype::text as kind \
         from pg_type t join pg_namespace n on n.oid = t.typnamespace \
         left join pg_class c on c.oid = t.typrelid \
         where (t.typrelid = 0 or c.relkind = 'c') and t.typtype <> 'p' \
         and not (t.typinput = 'array_in'::regproc and t.typoutput = 'array_out'::regproc) \
         and not exists (select 1 from pg_depend d where d.objid = t.oid and d.deptype = 'e') \
         and n.nspname = any(current_schemas(false)) order by n.nspname, t.typname",
        QueryOptions::new().limit(RowLimit::DEFAULT),
    ))
}

pub(super) fn parse_type_rows(rows: &[Row]) -> Result<Vec<UserTypeInfo>, DbError> {
    rows.iter()
        .map(|row| {
            let kind = match read_text_named(row, "kind")?.as_str() {
                "c" => TypeKind::Composite,
                "d" => TypeKind::Domain,
                "e" => TypeKind::Enum,
                "r" => TypeKind::Range,
                "m" => TypeKind::Multirange,
                _ => TypeKind::Base,
            };
            Ok(UserTypeInfo {
                name: read_text_named(row, "name")?,
                schema: read_text_named(row, "schema")?,
                kind,
            })
        })
        .collect()
}

pub(crate) async fn list_types(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
) -> Result<Vec<UserTypeInfo>, DbError> {
    let (sql, opts) = list_types_query(dialect)?;
    let rows = target.fetch_all(sql, opts).await?;
    parse_type_rows(&rows)
}

pub(crate) async fn has_columns_match(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
    table: impl IntoSchemaTable,
    columns: impl IntoColumns,
) -> Result<bool, DbError> {
    let existing = list_columns(target, dialect, table).await?;
    let required = columns.into_columns();
    Ok(required.iter().all(|req| {
        existing
            .iter()
            .any(|col| col.name.eq_ignore_ascii_case(req))
    }))
}

pub(crate) async fn has_index_match(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
    table: impl IntoSchemaTable,
    index: impl IntoIndexName,
    unique_only: bool,
) -> Result<bool, DbError> {
    let existing = list_indexes(target, dialect, table).await?;
    let needle = index.into_index_name();
    Ok(existing
        .iter()
        .any(|idx| (!unique_only || idx.unique || idx.primary) && idx.matches(&needle)))
}

pub(crate) async fn view_exists(
    target: QueryTarget<'_, '_>,
    dialect: Dialect,
    view: impl IntoSchemaTable,
) -> Result<bool, DbError> {
    let view_ref = view.into_schema_table();
    validate_table_ref(&view_ref)?;
    let list = list_views(
        target,
        dialect,
        view_ref.schema.as_ref().map(crate::query::Ident::as_str),
    )
    .await?;
    Ok(list
        .iter()
        .any(|v| v.name.eq_ignore_ascii_case(view_ref.table.as_str())))
}

fn pg_qualified(table: &TableRef) -> String {
    match &table.schema {
        Some(_) => {
            let quoted_schema = table.schema.as_ref().map_or_else(String::new, |s| {
                format!("\"{}\".", s.as_str().replace('"', "\"\""))
            });
            format!(
                "{quoted_schema}\"{}\"",
                table.table.as_str().replace('"', "\"\"")
            )
        }
        None => format!("\"{}\"", table.table.as_str().replace('"', "\"\"")),
    }
}

fn sqlite_schema(table: &TableRef) -> &str {
    table
        .schema
        .as_ref()
        .map_or("main", crate::query::Ident::as_str)
}

fn parse_column_row(dialect: Dialect, row: &Row) -> Result<ColumnInfo, DbError> {
    let mut default = read_opt_text_cell(row, "default_value")?;
    if dialect == Dialect::MariaDb && default.as_deref() == Some("NULL") {
        default = None;
    }
    Ok(ColumnInfo {
        name: read_text_named(row, "name")?,
        type_name: read_text_named(row, "type_name")?,
        nullable: read_bool_named(row, "nullable")?,
        default,
        auto_increment: read_opt_bool_named(row, "auto_increment")?.unwrap_or(false),
        comment: read_opt_text_cell(row, "comment")?,
    })
}

pub(super) fn parse_index_rows(rows: &[Row]) -> Result<Vec<IndexInfo>, DbError> {
    rows.iter()
        .map(|row| {
            let cols = read_opt_text_cell(row, "columns")?;
            Ok(IndexInfo {
                name: read_text_named(row, "name")?,
                columns: cols.map_or_default(|s| s.split(',').map(str::to_owned).collect()),
                unique: read_bool_named(row, "is_unique")?,
                primary: read_bool_named(row, "is_primary")?,
            })
        })
        .collect()
}

fn parse_fk_row(row: &Row) -> Result<ForeignKeyInfo, DbError> {
    let parse_cols = |col: &str| -> Result<Vec<String>, DbError> {
        Ok(read_text_named(row, col)?
            .split(',')
            .map(str::to_owned)
            .collect())
    };
    let parse_action = |col: &str| -> Result<ReferentialAction, DbError> {
        let raw = read_text_named(row, col)?;
        let normalized = raw.replace('_', " ");
        ReferentialAction::parse(&normalized).ok_or_else(|| DbError::new(ErrorKind::Decode))
    };
    Ok(ForeignKeyInfo {
        name: read_opt_text_cell(row, "name")?,
        columns: parse_cols("columns")?,
        foreign_schema: read_text_named(row, "foreign_schema")?,
        foreign_table: read_text_named(row, "foreign_table")?,
        foreign_columns: parse_cols("foreign_columns")?,
        on_update: parse_action("on_update")?,
        on_delete: parse_action("on_delete")?,
    })
}

fn read_i64_cell(row: &Row, ordinal: usize) -> Result<i64, DbError> {
    match row.value_at(ordinal)? {
        Value::I64(n) => Ok(n),
        Value::Bool(b) => Ok(i64::from(b)),
        _ => Err(DbError::new(ErrorKind::WrongType)),
    }
}

fn read_bool_named(row: &Row, col: &str) -> Result<bool, DbError> {
    match row.value_ref(col)? {
        Value::Bool(b) => Ok(*b),
        Value::I64(n) => Ok(*n != 0),
        _ => Err(DbError::new(ErrorKind::WrongType)),
    }
}

fn read_opt_bool_named(row: &Row, col: &str) -> Result<Option<bool>, DbError> {
    match row.value_ref(col)? {
        Value::Null(_) => Ok(None),
        Value::Bool(b) => Ok(Some(*b)),
        Value::I64(n) => Ok(Some(*n != 0)),
        _ => Err(DbError::new(ErrorKind::WrongType)),
    }
}

fn read_text_named(row: &Row, col: &str) -> Result<String, DbError> {
    match row.value_ref(col)? {
        Value::Text(s) => Ok(s.clone()),
        Value::Bytes(bytes) => std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| DbError::new(ErrorKind::Decode)),
        _ => Err(DbError::new(ErrorKind::WrongType)),
    }
}

fn read_opt_text_cell(row: &Row, col: &str) -> Result<Option<String>, DbError> {
    match row.value_ref(col)? {
        Value::Null(_) => Ok(None),
        Value::Text(s) => Ok(Some(s.clone())),
        Value::Bytes(bytes) => std::str::from_utf8(bytes)
            .map(|s| Some(s.to_owned()))
            .map_err(|_| DbError::new(ErrorKind::Decode)),
        _ => Err(DbError::new(ErrorKind::WrongType)),
    }
}

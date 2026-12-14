//! Fixed, parameterized default-constraint teardown shared with the provider gate.

#[doc(hidden)]
pub const DROP_DEFAULT_PREFIX: &str = "EXEC sys.sp_executesql N'DECLARE @ddl nvarchar(max);\nSELECT @ddl = N''ALTER TABLE '' + QUOTENAME(OBJECT_SCHEMA_NAME(d.parent_object_id))\n    + N''.'' + QUOTENAME(OBJECT_NAME(d.parent_object_id))\n    + N'' DROP CONSTRAINT '' + QUOTENAME(d.name)\nFROM sys.default_constraints AS d\nWHERE d.parent_object_id = OBJECT_ID(@obj, N''U'')\n  AND COL_NAME(d.parent_object_id, d.parent_column_id) = @col;\nIF @ddl IS NOT NULL EXEC sys.sp_executesql @ddl;', N'@obj nvarchar(517), @col sysname', ";

/// Fixed prefix used to recognize the compiler's guarded schema creation.
#[doc(hidden)]
pub const CREATE_SCHEMA_GUARD_PREFIX: &str =
    "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ";

/// Canonical guarded schema batch. Callers must validate `name` as an identifier.
#[doc(hidden)]
#[must_use]
pub fn guarded_create_schema(name: &str) -> String {
    let quoted_name = name.replace(']', "]]");
    let literal_name = name.replace('\'', "''");
    let statement = format!("CREATE SCHEMA [{quoted_name}]").replace('\'', "''");
    format!("{CREATE_SCHEMA_GUARD_PREFIX}N'{literal_name}') EXEC(N'{statement}')")
}

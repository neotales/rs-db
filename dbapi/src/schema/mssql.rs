//! Fixed, parameterized default-constraint teardown shared with the provider gate.

#[doc(hidden)]
pub const DROP_DEFAULT_PREFIX: &str = "EXEC sys.sp_executesql N'DECLARE @ddl nvarchar(max);\nSELECT @ddl = N''ALTER TABLE '' + QUOTENAME(OBJECT_SCHEMA_NAME(d.parent_object_id))\n    + N''.'' + QUOTENAME(OBJECT_NAME(d.parent_object_id))\n    + N'' DROP CONSTRAINT '' + QUOTENAME(d.name)\nFROM sys.default_constraints AS d\nWHERE d.parent_object_id = OBJECT_ID(@obj, N''U'')\n  AND COL_NAME(d.parent_object_id, d.parent_column_id) = @col;\nIF @ddl IS NOT NULL EXEC sys.sp_executesql @ddl;', N'@obj nvarchar(517), @col sysname', ";

//! Procedural macros for row conversion, typed table metadata, SQL queries, and models.
//!
//! The macros validate their input during compilation. For example, an unsupported
//! model option is rejected:
//!
//! ```compile_fail
//! #[neotales_dbapi_macros::model(unknown)]
//! struct Invalid { id: i64 }
//! ```

#![forbid(unsafe_code)]

mod from_row;
mod model;
mod sql_macro;
mod table;
mod to_row;

use proc_macro::TokenStream;

/// Defines a checked, explicit-executor model with typed columns and row conversion.
///
/// Put this attribute before derives. `table`, `schema`, `primary_key` and `crate` take
/// strings; `timestamps`, `soft_deletes` and `hooks` are flags. Keys are never mass assignable.
/// `Debug` derives below this attribute redact `#[hidden]` fields. With hidden fields,
/// independently implemented or earlier derived `Debug` is rejected.
///
/// ```compile_fail
/// #[neotales_dbapi_macros::model(unknown)]
/// struct Invalid { id: i64 }
/// ```
///
/// Conditional schema fields are unsupported.
///
/// ```compile_fail
/// #[neotales_dbapi_macros::model]
/// struct Conditional {
///     id: i64,
///     #[cfg(any())]
///     absent: String,
/// }
/// ```
///
/// ```compile_fail
/// #[neotales_dbapi_macros::model]
/// struct ConditionalAttribute {
///     id: i64,
///     #[cfg_attr(all(), allow(dead_code))]
///     conditional: String,
/// }
/// ```
#[proc_macro_attribute]
pub fn model(args: TokenStream, item: TokenStream) -> TokenStream {
    model::expand(args.into(), item.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives `neotales_dbapi::FromRow` for a struct.
///
/// Supported attributes under `#[db(...)]`:
/// - Struct level: `crate = "path::to::neotales_dbapi"`
/// - Field level: `rename = "column"`, `default`, `flatten`, `try_from = "WireType"`
///
/// ```compile_fail
/// use neotales_dbapi_macros::FromRow;
///
/// #[derive(FromRow)]
/// enum NotAStruct {
///     A,
/// }
/// ```
#[proc_macro_derive(FromRow, attributes(db))]
pub fn derive_from_row(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    from_row::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives compile-time `TypedCol<T>` column constants and table metadata (`TABLE`, `SCHEMA`,
/// `table()`, `columns()`, `primary_key()`) for a struct.
///
/// Supported attributes under `#[db(...)]`:
/// - Struct level: `table = "name"`, `schema = "name"`, `crate = "path::to::neotales_dbapi"`
/// - Field level: `rename = "column"`, `primary_key`, `skip`
///
/// ```compile_fail
/// use neotales_dbapi_macros::Table;
///
/// #[derive(Table)]
/// #[db(table = "")]
/// struct EmptyTableName {
///     id: i64,
/// }
/// ```
#[proc_macro_derive(Table, attributes(db))]
pub fn derive_table(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    table::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives `neotales_dbapi::ToRow` (`to_named_row`) for named-field structs.
///
/// Supported attributes under `#[db(...)]`:
/// - Struct level: `crate = "path::to::neotales_dbapi"`
/// - Field level: `rename = "column"`, `skip`, `skip_if_none`
#[proc_macro_derive(ToRow, attributes(db))]
pub fn derive_to_row(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    to_row::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Builds a parameter-bound `SqlQuery` from a template literal with `{expr}` and `{...list}`
/// interpolations.
///
/// Use `{{` and `}}` for literal braces. Values are never interpolated into SQL text; each
/// placeholder becomes a bound `Parameter` checked at render time against the target `Dialect`.
///
/// ```compile_fail
/// use neotales_dbapi_macros::sql;
/// let _bad = sql!("SELECT * FROM users WHERE id = {unclosed");
/// ```
///
/// ```compile_fail
/// use neotales_dbapi_macros::sql;
/// let _bad = sql!("SELECT * FROM users WHERE id = {}");
/// ```
///
/// ```compile_fail
/// use neotales_dbapi_macros::sql;
/// let _bad = sql!("SELECT * FROM users WHERE id = }");
/// ```
#[proc_macro]
pub fn sql(input: TokenStream) -> TokenStream {
    sql_macro::expand(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

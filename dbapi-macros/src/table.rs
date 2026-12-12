use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};
use syn::{Data, DeriveInput, Fields, Lit, LitStr, Path, spanned::Spanned};

#[derive(Default)]
struct ContainerArgs {
    table: Option<String>,
    schema: Option<String>,
    crate_path: Option<Path>,
}

#[derive(Default)]
struct FieldArgs {
    rename: Option<String>,
    primary_key: bool,
    skip: bool,
}

pub(crate) fn validate_sql_ident_str(value: &str, span: proc_macro2::Span) -> syn::Result<()> {
    if value.is_empty()
        || value.len() > 128
        || value.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7f)
    {
        return Err(syn::Error::new(
            span,
            "SQL identifier must be 1..=128 bytes with no NUL or ASCII control characters",
        ));
    }
    Ok(())
}

pub(crate) fn to_snake_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    for (idx, ch) in name.char_indices() {
        if ch.is_uppercase() {
            if idx > 0 {
                out.push('_');
            }
            for lower in ch.to_lowercase() {
                out.push(lower);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn parse_container_args(attrs: &[syn::Attribute]) -> syn::Result<ContainerArgs> {
    let mut args = ContainerArgs::default();
    for attr in attrs {
        if !attr.path().is_ident("db") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("table") {
                let value: Lit = meta.value()?.parse()?;
                if let Lit::Str(lit_str) = value {
                    let name = lit_str.value();
                    validate_sql_ident_str(&name, lit_str.span())?;
                    args.table = Some(name);
                    Ok(())
                } else {
                    Err(syn::Error::new_spanned(
                        value,
                        "expected string literal for `#[db(table = \"...\")]`",
                    ))
                }
            } else if meta.path.is_ident("schema") {
                let value: Lit = meta.value()?.parse()?;
                if let Lit::Str(lit_str) = value {
                    let name = lit_str.value();
                    validate_sql_ident_str(&name, lit_str.span())?;
                    args.schema = Some(name);
                    Ok(())
                } else {
                    Err(syn::Error::new_spanned(
                        value,
                        "expected string literal for `#[db(schema = \"...\")]`",
                    ))
                }
            } else if meta.path.is_ident("crate") {
                let value: Lit = meta.value()?.parse()?;
                if let Lit::Str(lit_str) = value {
                    args.crate_path = Some(syn::parse_str::<Path>(&lit_str.value())?);
                    Ok(())
                } else {
                    Err(syn::Error::new_spanned(
                        value,
                        "expected string literal for `#[db(crate = \"...\")]`",
                    ))
                }
            } else {
                Err(meta.error("unsupported container attribute on `Table`"))
            }
        })?;
    }
    Ok(args)
}

fn parse_field_args(attrs: &[syn::Attribute]) -> syn::Result<FieldArgs> {
    let mut args = FieldArgs::default();
    for attr in attrs {
        if !attr.path().is_ident("db") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("rename") {
                let value: Lit = meta.value()?.parse()?;
                if let Lit::Str(lit_str) = value {
                    let name = lit_str.value();
                    validate_sql_ident_str(&name, lit_str.span())?;
                    args.rename = Some(name);
                    Ok(())
                } else {
                    Err(syn::Error::new_spanned(
                        value,
                        "expected string literal for `#[db(rename = \"...\")]`",
                    ))
                }
            } else if meta.path.is_ident("primary_key") {
                args.primary_key = true;
                Ok(())
            } else if meta.path.is_ident("skip") {
                args.skip = true;
                Ok(())
            } else if meta.path.is_ident("default")
                || meta.path.is_ident("flatten")
                || meta.path.is_ident("skip_if_none")
            {
                // Shared `#[db(...)]` attribute namespace with `#[derive(FromRow)]`.
                Ok(())
            } else if meta.path.is_ident("try_from") {
                let _: Lit = meta.value()?.parse()?;
                Ok(())
            } else {
                Err(meta.error("unsupported field attribute on `Table`"))
            }
        })?;
    }
    Ok(args)
}

struct ColumnDefs {
    consts: Vec<TokenStream>,
    lits: Vec<LitStr>,
    primary_key: Option<LitStr>,
}

fn collect_columns(
    fields: &syn::FieldsNamed,
    vis: &syn::Visibility,
    crate_path: &Path,
    table_lit: &LitStr,
) -> syn::Result<ColumnDefs> {
    let mut consts = Vec::with_capacity(fields.named.len());
    let mut lits = Vec::with_capacity(fields.named.len());
    let mut primary_key: Option<LitStr> = None;

    for field in &fields.named {
        let args = parse_field_args(&field.attrs)?;
        if args.skip {
            continue;
        }
        let field_ident = field
            .ident
            .as_ref()
            .ok_or_else(|| syn::Error::new_spanned(field, "expected named field"))?;
        let raw_ident = field_ident.to_string();
        let default_col = raw_ident
            .strip_prefix("r#")
            .map_or(raw_ident.clone(), ToOwned::to_owned);
        let col_name = args.rename.unwrap_or(default_col);
        validate_sql_ident_str(&col_name, field.span())?;
        let col_lit = LitStr::new(&col_name, field.span());
        if args.primary_key && primary_key.is_none() {
            primary_key = Some(col_lit.clone());
        }
        lits.push(col_lit.clone());

        let field_ty = &field.ty;
        let doc_msg = format!("Typed column descriptor for column `{col_name}`.");
        consts.push(quote_spanned! { field.span() =>
            #[doc = #doc_msg]
            #[allow(non_upper_case_globals)]
            #vis const #field_ident: #crate_path::query::TypedCol<#field_ty> =
                match Self::SCHEMA {
                    ::core::option::Option::Some(schema) =>
                        #crate_path::query::TypedCol::new(#table_lit, #col_lit).with_schema(schema),
                    ::core::option::Option::None =>
                        #crate_path::query::TypedCol::new(#table_lit, #col_lit),
                };
        });
    }

    Ok(ColumnDefs {
        consts,
        lits,
        primary_key,
    })
}

pub(crate) fn expand(input: &DeriveInput) -> syn::Result<TokenStream> {
    let container = parse_container_args(&input.attrs)?;
    let crate_path: Path = container
        .crate_path
        .unwrap_or_else(|| syn::parse_quote!(::neotales_dbapi));
    let vis = &input.vis;
    let struct_ident = &input.ident;
    let table_name = container
        .table
        .unwrap_or_else(|| to_snake_case(&struct_ident.to_string()));
    validate_sql_ident_str(&table_name, struct_ident.span())?;
    let table_lit = LitStr::new(&table_name, struct_ident.span());

    let schema_const = if let Some(schema) = &container.schema {
        let schema_lit = LitStr::new(schema, struct_ident.span());
        quote! { ::core::option::Option::Some(#schema_lit) }
    } else {
        quote! { ::core::option::Option::None }
    };

    let table_expr = if let Some(schema) = &container.schema {
        let schema_lit = LitStr::new(schema, struct_ident.span());
        quote! {
            #crate_path::query::TableRef::with_schema_ident(
                const { #crate_path::query::Ident::from_static(#schema_lit) },
                const { #crate_path::query::Ident::from_static(#table_lit) },
            )
        }
    } else {
        quote! {
            #crate_path::query::TableRef::from_ident(
                const { #crate_path::query::Ident::from_static(#table_lit) },
            )
        }
    };

    let Data::Struct(data_struct) = &input.data else {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "`#[derive(Table)]` supports structs with named fields only",
        ));
    };
    let Fields::Named(fields) = &data_struct.fields else {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "`#[derive(Table)]` supports structs with named fields only",
        ));
    };

    let cols = collect_columns(fields, vis, &crate_path, &table_lit)?;
    let col_lits = cols.lits;
    let col_consts = cols.consts;
    let pk_expr = if let Some(lit) = cols.primary_key {
        quote! { ::core::option::Option::Some(#lit) }
    } else {
        quote! { ::core::option::Option::None }
    };

    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    Ok(quote! {
        impl #impl_generics #struct_ident #ty_generics #where_clause {
            #[doc = "Database table name."]
            #vis const TABLE: &'static str = #table_lit;

            #[doc = "Optional database schema qualifier."]
            #vis const SCHEMA: ::core::option::Option<&'static str> = #schema_const;

            #[doc = "Returns a `TableRef` pointing to this table."]
            #[must_use]
            #vis const fn table() -> #crate_path::query::TableRef {
                #table_expr
            }

            #[doc = "Returns the static list of SQL column names defined on this table."]
            #[must_use]
            #vis const fn columns() -> &'static [&'static str] {
                &[#(#col_lits),*]
            }

            #[doc = "Returns the primary key column name declared via `#[db(primary_key)]`, if any."]
            #[must_use]
            #vis const fn primary_key() -> ::core::option::Option<&'static str> {
                #pk_expr
            }

            #(#col_consts)*
        }
    })
}

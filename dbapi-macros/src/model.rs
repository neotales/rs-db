use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use std::collections::HashSet;
use syn::{
    Attribute, Data, DeriveInput, Fields, LitStr, Path, Token, Type, parse::Parser,
    punctuated::Punctuated, spanned::Spanned,
};

#[derive(Default)]
struct Options {
    table: Option<LitStr>,
    schema: Option<LitStr>,
    primary_key: Option<LitStr>,
    crate_path: Option<LitStr>,
    timestamps: bool,
    soft_deletes: bool,
    hooks: bool,
}
#[allow(clippy::struct_excessive_bools)] // Independent attribute flags, not runtime states.
struct Field {
    ident: syn::Ident,
    ty: Type,
    wire: Type,
    column: LitStr,
    key: bool,
    default: bool,
    fillable: bool,
    guarded: bool,
    hidden: bool,
    skip: bool,
    skip_none: bool,
    cast: bool,
    optional: bool,
    relations: Vec<Attribute>,
}
fn option_inner(ty: &Type) -> Option<&Type> {
    let Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    if segment.ident != "Option" {
        return None;
    }
    let syn::PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    match args.args.first()? {
        syn::GenericArgument::Type(ty) => Some(ty),
        _ => None,
    }
}
fn name(ident: &syn::Ident) -> String {
    ident.to_string().trim_start_matches("r#").to_owned()
}
fn error(node: impl ToTokens, message: &str) -> syn::Error {
    syn::Error::new_spanned(node, message)
}
fn validate_field_attributes(field: &syn::Field) -> syn::Result<()> {
    for attr in &field.attrs {
        if attr.path().is_ident("cfg") || attr.path().is_ident("cfg_attr") {
            return Err(error(
                attr,
                "conditional schema fields are not supported on #[model]",
            ));
        }
        if attr.path().is_ident("db") {
            return Err(error(attr, "do not mix #[db] with #[model]"));
        }
    }
    Ok(())
}
fn parse_field(field: &mut syn::Field) -> syn::Result<Field> {
    validate_field_attributes(field)?;
    let ident = field
        .ident
        .clone()
        .ok_or_else(|| error(&*field, "expected named field"))?;
    let mut out = Field {
        ident: ident.clone(),
        ty: field.ty.clone(),
        wire: field.ty.clone(),
        column: LitStr::new(&name(&ident), ident.span()),
        key: false,
        default: false,
        fillable: false,
        guarded: false,
        hidden: false,
        skip: false,
        skip_none: false,
        cast: false,
        optional: option_inner(&field.ty).is_some(),
        relations: Vec::new(),
    };
    let mut seen = HashSet::new();
    let mut preserved = Vec::new();
    for attr in std::mem::take(&mut field.attrs) {
        let Some(attr_name) = attr.path().get_ident().map(ToString::to_string) else {
            preserved.push(attr);
            continue;
        };
        if matches!(
            attr_name.as_str(),
            "belongs_to" | "has_one" | "has_many" | "belongs_to_many"
        ) {
            out.relations.push(attr);
            continue;
        }
        if !matches!(
            attr_name.as_str(),
            "key"
                | "column"
                | "default"
                | "fillable"
                | "guarded"
                | "hidden"
                | "skip"
                | "skip_if_none"
                | "cast"
        ) {
            preserved.push(attr);
            continue;
        }
        if !seen.insert(attr_name.clone()) {
            return Err(error(attr, "duplicate model field attribute"));
        }
        match attr_name.as_str() {
            "column" => out.column = attr.parse_args()?,
            "cast" => {
                out.wire = attr.parse_args()?;
                out.cast = true;
            }
            flag => {
                if !matches!(attr.meta, syn::Meta::Path(_)) {
                    return Err(error(attr, "expected a bare field flag"));
                }
                match flag {
                    "key" => out.key = true,
                    "default" => out.default = true,
                    "fillable" => out.fillable = true,
                    "guarded" => out.guarded = true,
                    "hidden" => out.hidden = true,
                    "skip" => out.skip = true,
                    "skip_if_none" => out.skip_none = true,
                    _ => unreachable!(),
                }
            }
        }
    }
    field.attrs = preserved;
    crate::table::validate_sql_ident_str(&out.column.value(), out.column.span())?;
    if out.fillable && out.guarded {
        return Err(error(field, "fillable and guarded conflict"));
    }
    if out.skip_none && !out.optional {
        return Err(error(field, "skip_if_none requires Option"));
    }
    if out.skip
        && (out.key
            || out.cast
            || out.fillable
            || out.guarded
            || out.hidden
            || out.skip_none
            || !out.relations.is_empty())
    {
        return Err(error(field, "skip conflicts with SQL field attributes"));
    }
    Ok(out)
}
fn relation_tokens(
    field: &Field,
    key: &Field,
    model: &syn::Ident,
    krate: &Path,
    names: &mut HashSet<String>,
) -> syn::Result<Vec<TokenStream>> {
    let mut out = Vec::new();
    for attr in &field.relations {
        let kind = attr
            .path()
            .get_ident()
            .expect("relation attribute")
            .to_string();
        let mut target: Option<Type> = None;
        let mut options = std::collections::HashMap::<String, LitStr>::new();
        attr.parse_args_with(|input: syn::parse::ParseStream<'_>| {
            target = Some(input.parse()?);
            while !input.is_empty() {
                input.parse::<Token![,]>()?;
                if input.is_empty() {
                    break;
                }
                let option: syn::Ident = input.parse()?;
                input.parse::<Token![=]>()?;
                let value: LitStr = input.parse()?;
                if options.insert(option.to_string(), value).is_some() {
                    return Err(error(option, "duplicate relation option"));
                }
            }
            Ok(())
        })?;
        let target = target.ok_or_else(|| error(attr, "expected related model"))?;
        let relation_name = options
            .remove("name")
            .ok_or_else(|| error(attr, "relation requires name"))?;
        let ident: syn::Ident = syn::parse_str(&relation_name.value())
            .map_err(|_| error(&relation_name, "invalid relation name"))?;
        if !names.insert(name(&ident)) {
            return Err(error(&relation_name, "generated-name collision"));
        }
        let mut required = |name: &str| -> syn::Result<LitStr> {
            let value = options
                .remove(name)
                .ok_or_else(|| error(attr, "missing required relation option"))?;
            crate::table::validate_sql_ident_str(&value.value(), value.span())?;
            Ok(value)
        };
        let tokens = if kind == "belongs_to" {
            if field.cast || field.skip {
                return Err(error(attr, "relation keys cannot be cast or skipped"));
            }
            let member = &field.ident;
            let extract = if field.optional {
                quote!(::core::clone::Clone::clone(&self_value.#member))
            } else {
                quote!(::core::option::Option::Some(::core::clone::Clone::clone(&self_value.#member)))
            };
            quote! {
                #[doc = "Batch parent relation descriptor."]
                #[allow(non_upper_case_globals, clippy::clone_on_copy)]
                pub const #ident: #krate::model::BelongsTo<#model, #target> =
                    #krate::model::BelongsTo { foreign_key: |self_value| #extract };
            }
        } else {
            if field.ident != key.ident {
                return Err(error(
                    attr,
                    "child and pivot relations must be on the primary key",
                ));
            }
            if kind == "belongs_to_many" {
                let table = required("table")?;
                let parent = required("parent_fk")?;
                let related = required("related_fk")?;
                if parent.value() == related.value() {
                    return Err(error(attr, "pivot key columns must differ"));
                }
                quote! {
                    #[doc = "Batch pivot relation descriptor."]
                    #[allow(non_upper_case_globals)]
                    pub const #ident: #krate::model::BelongsToMany<#model, #target> =
                        #krate::model::BelongsToMany::new(#table, #parent, #related);
                }
            } else {
                let foreign = required("foreign_key")?;
                let descriptor = if kind == "has_one" {
                    quote!(HasOne)
                } else {
                    quote!(HasMany)
                };
                quote! {
                    #[doc = "Batch child relation descriptor."]
                    #[allow(non_upper_case_globals)]
                    pub const #ident: #krate::model::#descriptor<#model, #target> =
                        #krate::model::#descriptor::new(#foreign);
                }
            }
        };
        if !options.is_empty() {
            return Err(error(attr, "unknown relation option"));
        }
        out.push(tokens);
    }
    Ok(out)
}

#[allow(clippy::too_many_lines)] // Keep normalization, validation and the emitted contract together.
pub(crate) fn expand(args: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let mut options = Options::default();
    let mut seen = HashSet::new();
    syn::meta::parser(|meta| {
        let option = meta
            .path
            .get_ident()
            .ok_or_else(|| meta.error("unknown model option"))?
            .to_string();
        if !seen.insert(option.clone()) {
            return Err(meta.error("duplicate model option"));
        }
        match option.as_str() {
            "table" => options.table = Some(meta.value()?.parse()?),
            "schema" => options.schema = Some(meta.value()?.parse()?),
            "primary_key" => options.primary_key = Some(meta.value()?.parse()?),
            "crate" => options.crate_path = Some(meta.value()?.parse()?),
            "timestamps" => options.timestamps = true,
            "soft_deletes" => options.soft_deletes = true,
            "hooks" => options.hooks = true,
            _ => return Err(meta.error("unknown model option")),
        }
        Ok(())
    })
    .parse2(args)?;
    let mut input: DeriveInput = syn::parse2(item)?;
    if !input.generics.params.is_empty() || input.generics.where_clause.is_some() {
        return Err(error(&input, "models must be non-generic"));
    }
    for attr in &input.attrs {
        if attr.path().is_ident("db") {
            return Err(error(attr, "do not mix #[db] with #[model]"));
        }
        if attr.path().is_ident("derive") {
            let derives = attr.parse_args_with(Punctuated::<Path, Token![,]>::parse_terminated)?;
            for path in derives {
                if path.segments.last().is_some_and(|segment| {
                    matches!(
                        segment.ident.to_string().as_str(),
                        "FromRow" | "Table" | "ToRow"
                    )
                }) {
                    return Err(error(
                        attr,
                        "model already generates FromRow, Table and ToRow",
                    ));
                }
            }
        }
    }
    let Data::Struct(data) = &mut input.data else {
        return Err(error(&input, "model requires a named struct"));
    };
    let Fields::Named(members) = &mut data.fields else {
        return Err(error(&input, "model requires named fields"));
    };
    let fields = members
        .named
        .iter_mut()
        .map(parse_field)
        .collect::<syn::Result<Vec<_>>>()?;
    let mut redacted_debug = false;
    if fields.iter().any(|field| field.hidden) {
        for attr in &mut input.attrs {
            if attr.path().is_ident("derive") {
                let mut derives =
                    attr.parse_args_with(Punctuated::<Path, Token![,]>::parse_terminated)?;
                derives = derives
                    .into_iter()
                    .filter(|path| {
                        let debug = path
                            .segments
                            .last()
                            .is_some_and(|segment| segment.ident == "Debug");
                        redacted_debug |= debug;
                        !debug
                    })
                    .collect();
                *attr = syn::parse_quote!(#[derive(#derives)]);
            }
        }
    }
    let debug_impl = redacted_debug.then(|| {
        let ident = &input.ident;
        let debug_fields = fields.iter().map(|field| {
            let member = &field.ident;
            let label = member.to_string();
            if field.hidden {
                quote! { builder.field(#label, &"[hidden]"); }
            } else {
                quote! { builder.field(#label, &self.#member); }
            }
        });
        quote! {
            impl ::core::fmt::Debug for #ident {
                fn fmt(&self, formatter: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                    let mut builder = formatter.debug_struct(::core::stringify!(#ident));
                    #(#debug_fields)*
                    builder.finish()
                }
            }
        }
    });
    // Rust expands derives above an attribute macro before passing it the item.
    // In that order we cannot replace Debug, so fail closed instead of retaining
    // an already-generated implementation that exposes hidden fields. Ambiguous
    // trait selection rejects an independently implemented Debug without imposing
    // Debug bounds on a hidden-field model that did not request the derive.
    let debug_guard = (fields.iter().any(|field| field.hidden) && !redacted_debug).then(|| {
        let ident = &input.ident;
        quote! {
            const _: fn() = || {
                trait ModelDebugMustBeGeneratedByModel<A> { fn check() {} }
                impl<T: ?::core::marker::Sized> ModelDebugMustBeGeneratedByModel<()> for T {}
                struct IndependentlyImplementedDebug;
                impl<T: ?::core::marker::Sized + ::core::fmt::Debug>
                    ModelDebugMustBeGeneratedByModel<IndependentlyImplementedDebug> for T {}
                let _ = <#ident as ModelDebugMustBeGeneratedByModel<_>>::check;
            };
        }
    });
    let keys: Vec<_> = fields.iter().filter(|field| field.key).collect();
    if keys.len() > 1 || (options.primary_key.is_some() && !keys.is_empty()) {
        return Err(error(&input, "conflicting primary key declarations"));
    }
    let key_name = options
        .primary_key
        .as_ref()
        .map_or("id".to_owned(), LitStr::value);
    let key = keys
        .first()
        .copied()
        .or_else(|| fields.iter().find(|field| name(&field.ident) == key_name))
        .ok_or_else(|| error(&input, "primary key field not found"))?;
    if key.optional || key.cast || key.skip {
        return Err(error(
            &key.ident,
            "key must be non-optional, uncast and not skipped",
        ));
    }
    let table = options.table.unwrap_or_else(|| {
        LitStr::new(
            &crate::table::to_snake_case(&name(&input.ident)),
            input.ident.span(),
        )
    });
    crate::table::validate_sql_ident_str(&table.value(), table.span())?;
    if let Some(schema) = &options.schema {
        crate::table::validate_sql_ident_str(&schema.value(), schema.span())?;
    }
    let krate: Path = options.crate_path.as_ref().map_or_else(
        || Ok(syn::parse_quote!(::neotales_dbapi)),
        |value| syn::parse_str(&value.value()),
    )?;
    let mut managed = Vec::new();
    for (enabled, field_name) in [
        (options.timestamps, "created_at"),
        (options.timestamps, "updated_at"),
        (options.soft_deletes, "deleted_at"),
    ] {
        if !enabled {
            continue;
        }
        let field = fields
            .iter()
            .find(|field| name(&field.ident) == field_name)
            .ok_or_else(|| error(&input, "missing managed timestamp field"))?;
        if field.skip
            || field.cast
            || field.fillable
            || field.key
            || field.ident == key.ident
            || !field.relations.is_empty()
            || (field_name == "deleted_at" && !field.optional)
        {
            return Err(error(&field.ident, "invalid managed timestamp field"));
        }
        managed.push(field);
    }
    let mut sql_names = HashSet::new();
    let mut names: HashSet<String> = [
        "TABLE",
        "SCHEMA",
        "table",
        "columns",
        "primary_key",
        "key",
        "query",
        "create",
        "visible_attributes",
        "PRIMARY_KEY",
        "CREATED_AT",
        "UPDATED_AT",
        "DELETED_AT",
        "FIELDS",
        "from_row",
        "from_rows",
        "to_named_row",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    for field in &fields {
        if field.skip {
            continue;
        }
        if !sql_names.insert(field.column.value()) {
            return Err(error(&field.ident, "duplicate SQL column"));
        }
        if !names.insert(name(&field.ident)) {
            return Err(error(&field.ident, "generated-name collision"));
        }
    }
    let ident = &input.ident;
    let relations = fields
        .iter()
        .map(|field| relation_tokens(field, key, ident, &krate, &mut names))
        .collect::<syn::Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    // Normalize once, then adapt the private inputs to the existing three code generators.
    let mut normalized = input.clone();
    let crate_lit = LitStr::new(&krate.to_token_stream().to_string(), ident.span());
    normalized.attrs = vec![syn::parse_quote!(#[db(crate = #crate_lit, table = #table)])];
    if let Some(schema) = &options.schema {
        normalized
            .attrs
            .push(syn::parse_quote!(#[db(schema = #schema)]));
    }
    let Data::Struct(data) = &mut normalized.data else {
        unreachable!()
    };
    for (field, metadata) in data.fields.iter_mut().zip(&fields) {
        let column = &metadata.column;
        field.attrs = vec![syn::parse_quote!(#[db(rename = #column)])];
        if metadata.ident == key.ident {
            field.attrs.push(syn::parse_quote!(#[db(primary_key)]));
        }
        if metadata.default {
            field.attrs.push(syn::parse_quote!(#[db(default)]));
        }
        if metadata.skip {
            field.attrs.push(syn::parse_quote!(#[db(skip)]));
            field.attrs.push(syn::parse_quote!(#[__model_skip]));
        }
        if metadata.skip_none {
            field.attrs.push(syn::parse_quote!(#[db(skip_if_none)]));
        }
        if metadata.cast {
            let wire = &metadata.wire;
            let wire_lit = LitStr::new(&wire.to_token_stream().to_string(), wire.span());
            field
                .attrs
                .push(syn::parse_quote!(#[db(try_from = #wire_lit)]));
            field.attrs.push(syn::parse_quote!(#[__model_cast(#wire)]));
        }
    }
    let from_row = crate::from_row::expand_mode(&normalized, true)?;
    let to_row = crate::to_row::expand_mode(&normalized, true)?;
    let mut table_input = normalized;
    let Data::Struct(data) = &mut table_input.data else {
        unreachable!()
    };
    for (field, metadata) in data.fields.iter_mut().zip(&fields) {
        field.ty = metadata.wire.clone();
    }
    let table_impl = crate::table::expand(&table_input)?;
    let key_ty = &key.ty;
    let key_ident = &key.ident;
    let key_column = &key.column;
    let schema = options.schema.as_ref().map_or_else(
        || quote!(::core::option::Option::None),
        |schema| quote!(::core::option::Option::Some(#schema)),
    );
    let timestamp_column = |field_name: &str| {
        managed
            .iter()
            .find(|field| name(&field.ident) == field_name)
            .map_or_else(
                || quote!(::core::option::Option::None),
                |field| {
                    let column = &field.column;
                    quote!(::core::option::Option::Some(#column))
                },
            )
    };
    let created = timestamp_column("created_at");
    let updated = timestamp_column("updated_at");
    let deleted = timestamp_column("deleted_at");
    let metadata = fields.iter().filter(|field| !field.skip).map(|field| {
        let column = &field.column;
        let fillable = field.fillable;
        let hidden = field.hidden;
        let required = !field.optional && !field.default && !managed.iter().any(|managed| managed.ident == field.ident);
        let wire = &field.wire;
        let ty = &field.ty;
        let validation = if field.cast { quote! {
            let wire = <#wire as #krate::FromValue>::from_value(value)?;
            <#ty as ::core::convert::TryFrom<#wire>>::try_from(wire)
                .map_err(|_| #krate::DbError::new(#krate::ErrorKind::Decode))?;
        } } else { quote! { <#ty as #krate::FromValue>::from_value(value)?; } };
        quote! { #krate::model::Field { column: #column, fillable: #fillable, hidden: #hidden, required: #required,
            validate: |value| { #validation ::core::result::Result::Ok(()) } } }
    }).collect::<Vec<_>>();
    let hooks = (!options.hooks).then(|| quote!(impl #krate::model::ModelHooks for #ident {}));
    Ok(quote! {
        #input
        #debug_impl
        #debug_guard
        #from_row
        #table_impl
        #to_row
        #hooks
        impl #ident { #(#relations)* }
        impl #krate::model::Model for #ident {
            type Key = #key_ty;
            const TABLE: &'static str = #table;
            const SCHEMA: ::core::option::Option<&'static str> = #schema;
            const PRIMARY_KEY: &'static str = #key_column;
            const CREATED_AT: ::core::option::Option<&'static str> = #created;
            const UPDATED_AT: ::core::option::Option<&'static str> = #updated;
            const DELETED_AT: ::core::option::Option<&'static str> = #deleted;
            const FIELDS: &'static [#krate::model::Field] = &[#(#metadata),*];
            fn key(&self) -> &Self::Key { &self.#key_ident }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::expand;
    use quote::quote;

    // Pure parser/normalizer contract: exact diagnostic classes, without running a compiler.
    #[test]
    #[allow(clippy::too_many_lines)] // Table-driven parser fixtures, expanded by rustfmt.
    fn invalid_model_shapes_options_conflicts_and_collisions_are_rejected() {
        let cases = [
            (
                quote!(),
                quote!(
                    struct Conditional {
                        id: i64,
                        #[cfg(any())]
                        absent: String,
                    }
                ),
                "conditional schema fields are not supported on #[model]",
            ),
            (
                quote!(),
                quote!(
                    struct Conditional {
                        id: i64,
                        #[cfg_attr(all(), allow(dead_code))]
                        conditional: String,
                    }
                ),
                "conditional schema fields are not supported on #[model]",
            ),
            (
                quote!(unknown),
                quote!(
                    struct User {
                        id: i64,
                    }
                ),
                "unknown model option",
            ),
            (
                quote!(table = "a", table = "b"),
                quote!(
                    struct User {
                        id: i64,
                    }
                ),
                "duplicate model option",
            ),
            (
                quote!(timestamps = true),
                quote!(
                    struct User {
                        id: i64,
                    }
                ),
                "expected",
            ),
            (
                quote!(),
                quote!(
                    struct User<T> {
                        id: T,
                    }
                ),
                "non-generic",
            ),
            (
                quote!(),
                quote!(
                    enum User {
                        Id,
                    }
                ),
                "named struct",
            ),
            (
                quote!(),
                quote!(
                    struct User(i64);
                ),
                "named fields",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: Option<i64>,
                    }
                ),
                "non-optional",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[key]
                        a: i64,
                        #[key]
                        b: i64,
                    }
                ),
                "conflicting primary",
            ),
            (
                quote!(primary_key = "id"),
                quote!(
                    struct User {
                        #[key]
                        id: i64,
                    }
                ),
                "conflicting primary",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: i64,
                        #[fillable]
                        #[guarded]
                        name: String,
                    }
                ),
                "conflict",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: i64,
                        #[fillable]
                        #[fillable]
                        name: String,
                    }
                ),
                "duplicate",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: i64,
                        #[skip_if_none]
                        name: String,
                    }
                ),
                "requires Option",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: i64,
                        #[column("id")]
                        name: String,
                    }
                ),
                "duplicate SQL",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: i64,
                        table: String,
                    }
                ),
                "generated-name",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: i64,
                        #[column("")]
                        name: String,
                    }
                ),
                "SQL identifier",
            ),
            (
                quote!(timestamps),
                quote!(
                    struct User {
                        id: i64,
                    }
                ),
                "missing managed",
            ),
            (
                quote!(soft_deletes),
                quote!(
                    struct User {
                        id: i64,
                        deleted_at: String,
                    }
                ),
                "invalid managed",
            ),
            (
                quote!(timestamps),
                quote!(
                    struct User {
                        id: i64,
                        #[cast(String)]
                        created_at: String,
                        updated_at: String,
                    }
                ),
                "invalid managed",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[cast(i64)]
                        id: i64,
                    }
                ),
                "uncast",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[skip]
                        id: i64,
                    }
                ),
                "not skipped",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: i64,
                        #[skip]
                        #[cast(i64)]
                        cache: i64,
                    }
                ),
                "skip conflicts",
            ),
            (
                quote!(),
                quote!(
                    #[derive(FromRow)]
                    struct User {
                        id: i64,
                    }
                ),
                "already generates",
            ),
            (
                quote!(),
                quote!(
                    #[db(table = "user")]
                    struct User {
                        id: i64,
                    }
                ),
                "do not mix",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[db(default)]
                        id: i64,
                    }
                ),
                "do not mix",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[has_many(Post, name = "id", foreign_key = "id")]
                        id: i64,
                    }
                ),
                "collision",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        id: i64,
                        #[has_many(Post, name = "posts", foreign_key = "id")]
                        other: i64,
                    }
                ),
                "primary key",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[has_many(Post, name = "posts")]
                        id: i64,
                    }
                ),
                "missing required",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[has_many(Post, name = "not valid", foreign_key = "id")]
                        id: i64,
                    }
                ),
                "invalid relation name",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[belongs_to(Post, name = "post", nonsense = "id")]
                        id: i64,
                    }
                ),
                "unknown relation",
            ),
            (
                quote!(),
                quote!(
                    struct User {
                        #[belongs_to_many(
                            Post,
                            name = "posts",
                            table = "pivot",
                            parent_fk = "id",
                            related_fk = "id"
                        )]
                        id: i64,
                    }
                ),
                "must differ",
            ),
        ];
        for (args, item, message) in cases {
            let failure = expand(args, item).expect_err(message).to_string();
            assert!(failure.contains(message), "{failure}: expected {message}");
        }
    }
}

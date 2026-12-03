use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};
use syn::{Data, DeriveInput, Expr, Fields, Lit, Path, spanned::Spanned};

struct ContainerArgs {
    crate_path: Path,
}

#[derive(Default)]
struct FieldArgs {
    rename: Option<String>,
    default: bool,
    flatten: bool,
    try_from: Option<syn::Type>,
}

fn default_crate_path() -> Path {
    syn::parse_quote!(::neotales_dbapi)
}

fn parse_container_args(attrs: &[syn::Attribute]) -> syn::Result<ContainerArgs> {
    let mut crate_path = default_crate_path();
    for attr in attrs {
        if !attr.path().is_ident("db") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("crate") {
                let value: Lit = meta.value()?.parse()?;
                if let Lit::Str(lit_str) = value {
                    crate_path = syn::parse_str::<Path>(&lit_str.value())?;
                    Ok(())
                } else {
                    Err(syn::Error::new_spanned(
                        value,
                        "expected string literal for `#[db(crate = \"...\")]`",
                    ))
                }
            } else if meta.path.is_ident("table") || meta.path.is_ident("schema") {
                // Shared `#[db(...)]` attribute namespace with `#[derive(Table)]`.
                let _: Lit = meta.value()?.parse()?;
                Ok(())
            } else {
                Err(meta.error("unsupported container attribute on `FromRow`"))
            }
        })?;
    }
    Ok(ContainerArgs { crate_path })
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
                    args.rename = Some(lit_str.value());
                    Ok(())
                } else {
                    Err(syn::Error::new_spanned(
                        value,
                        "expected string literal for `#[db(rename = \"...\")]`",
                    ))
                }
            } else if meta.path.is_ident("default") {
                args.default = true;
                Ok(())
            } else if meta.path.is_ident("flatten") {
                args.flatten = true;
                Ok(())
            } else if meta.path.is_ident("try_from") {
                let value: Lit = meta.value()?.parse()?;
                if let Lit::Str(lit_str) = value {
                    args.try_from = Some(syn::parse_str::<syn::Type>(&lit_str.value())?);
                    Ok(())
                } else {
                    Err(syn::Error::new_spanned(
                        value,
                        "expected string literal for `#[db(try_from = \"...\")]`",
                    ))
                }
            } else if meta.path.is_ident("primary_key") || meta.path.is_ident("skip") {
                // Shared `#[db(...)]` attribute namespace with `#[derive(Table)]`.
                Ok(())
            } else {
                Err(meta.error("unsupported field attribute on `FromRow`"))
            }
        })?;
    }
    Ok(args)
}

fn wrap_decode(
    crate_path: &Path,
    target_ty: &syn::Type,
    read_expr: &TokenStream,
    args: &FieldArgs,
    span: proc_macro2::Span,
) -> TokenStream {
    let decoded_expr = if let Some(wire_ty) = &args.try_from {
        quote_spanned! { span =>
            (#read_expr).and_then(|raw: #wire_ty| {
                <#target_ty as ::core::convert::TryFrom<#wire_ty>>::try_from(raw)
                    .map_err(|_| #crate_path::DbError::new(#crate_path::ErrorKind::Decode))
            })
        }
    } else {
        quote_spanned! { span =>
            {
                let res: ::core::result::Result<#target_ty, #crate_path::DbError> = #read_expr;
                res
            }
        }
    };

    if args.default {
        quote_spanned! { span =>
            match #decoded_expr {
                ::core::result::Result::Ok(value) => value,
                ::core::result::Result::Err(err)
                    if err.kind() == #crate_path::ErrorKind::Missing =>
                {
                    ::core::default::Default::default()
                }
                ::core::result::Result::Err(err) => {
                    return ::core::result::Result::Err(err);
                }
            }
        }
    } else {
        quote_spanned! { span =>
            (#decoded_expr)?
        }
    }
}

fn expand_named_fields(fields: &syn::FieldsNamed, crate_path: &Path) -> syn::Result<TokenStream> {
    let mut inits = Vec::with_capacity(fields.named.len());
    for field in &fields.named {
        let field_ident = field
            .ident
            .as_ref()
            .ok_or_else(|| syn::Error::new_spanned(field, "expected named field"))?;
        let field_ty = &field.ty;
        let args = parse_field_args(&field.attrs)?;

        if args.flatten && (args.rename.is_some() || args.try_from.is_some()) {
            return Err(syn::Error::new_spanned(
                field,
                "`#[db(flatten)]` cannot be combined with `rename` or `try_from`",
            ));
        }

        let init_expr = if args.flatten {
            let read_expr = quote_spanned! { field.span() =>
                <#field_ty as #crate_path::FromRow>::from_row(row)
            };
            wrap_decode(crate_path, field_ty, &read_expr, &args, field.span())
        } else {
            let col_name = args.rename.clone().unwrap_or_else(|| {
                let s = field_ident.to_string();
                s.strip_prefix("r#").map_or(s.clone(), ToOwned::to_owned)
            });
            let wire_ty = args.try_from.as_ref().unwrap_or(field_ty);
            let read_expr = quote_spanned! { field.span() =>
                row.read::<#wire_ty>(#col_name)
            };
            wrap_decode(crate_path, field_ty, &read_expr, &args, field.span())
        };
        inits.push(quote! { #field_ident: #init_expr });
    }
    Ok(quote! {
        ::core::result::Result::Ok(Self {
            #(#inits),*
        })
    })
}

fn expand_unnamed_fields(
    fields: &syn::FieldsUnnamed,
    crate_path: &Path,
) -> syn::Result<TokenStream> {
    let mut inits = Vec::with_capacity(fields.unnamed.len());
    for (col_idx, field) in fields.unnamed.iter().enumerate() {
        let field_ty = &field.ty;
        let args = parse_field_args(&field.attrs)?;
        if args.rename.is_some() {
            return Err(syn::Error::new_spanned(
                field,
                "`#[db(rename = \"...\")]` is not supported on tuple struct fields",
            ));
        }
        if args.flatten && args.try_from.is_some() {
            return Err(syn::Error::new_spanned(
                field,
                "`#[db(flatten)]` cannot be combined with `try_from`",
            ));
        }

        let init_expr = if args.flatten {
            let read_expr = quote_spanned! { field.span() =>
                <#field_ty as #crate_path::FromRow>::from_row(row)
            };
            wrap_decode(crate_path, field_ty, &read_expr, &args, field.span())
        } else {
            let idx_lit = Expr::Lit(syn::ExprLit {
                attrs: Vec::new(),
                lit: Lit::Int(syn::LitInt::new(&col_idx.to_string(), field.span())),
            });
            let wire_ty = args.try_from.as_ref().unwrap_or(field_ty);
            let read_expr = quote_spanned! { field.span() =>
                row.read_at::<#wire_ty>(#idx_lit)
            };
            wrap_decode(crate_path, field_ty, &read_expr, &args, field.span())
        };
        inits.push(init_expr);
    }
    Ok(quote! {
        ::core::result::Result::Ok(Self(
            #(#inits),*
        ))
    })
}

pub(crate) fn expand(input: &DeriveInput) -> syn::Result<TokenStream> {
    let container = parse_container_args(&input.attrs)?;
    let crate_path = &container.crate_path;
    let struct_ident = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let Data::Struct(data_struct) = &input.data else {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "`#[derive(FromRow)]` supports structs only",
        ));
    };

    let body = match &data_struct.fields {
        Fields::Named(fields) => expand_named_fields(fields, crate_path)?,
        Fields::Unnamed(fields) => expand_unnamed_fields(fields, crate_path)?,
        Fields::Unit => {
            return Err(syn::Error::new_spanned(
                &input.ident,
                "`#[derive(FromRow)]` cannot be derived for unit structs",
            ));
        }
    };

    Ok(quote! {
        impl #impl_generics #crate_path::FromRow for #struct_ident #ty_generics #where_clause {
            fn from_row(row: &#crate_path::Row) -> ::core::result::Result<Self, #crate_path::DbError> {
                #body
            }
        }
    })
}

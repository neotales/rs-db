use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};
use syn::{Data, DeriveInput, Fields, Lit, Path, spanned::Spanned};

struct ContainerArgs {
    crate_path: Path,
}

#[derive(Default)]
struct FieldArgs {
    rename: Option<String>,
    skip: bool,
    skip_if_none: bool,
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
                let _: Lit = meta.value()?.parse()?;
                Ok(())
            } else {
                Err(meta.error("unsupported container attribute on `ToRow`"))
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
            } else if meta.path.is_ident("skip") {
                args.skip = true;
                Ok(())
            } else if meta.path.is_ident("skip_if_none") {
                args.skip_if_none = true;
                Ok(())
            } else if meta.path.is_ident("primary_key")
                || meta.path.is_ident("default")
                || meta.path.is_ident("flatten")
            {
                Ok(())
            } else if meta.path.is_ident("try_from") {
                let _: Lit = meta.value()?.parse()?;
                Ok(())
            } else {
                Err(meta.error("unsupported field attribute on `ToRow`"))
            }
        })?;
    }
    Ok(args)
}

pub(crate) fn expand(input: &DeriveInput) -> syn::Result<TokenStream> {
    expand_mode(input, false)
}

pub(crate) fn expand_mode(input: &DeriveInput, model: bool) -> syn::Result<TokenStream> {
    let Data::Struct(data_struct) = &input.data else {
        return Err(syn::Error::new_spanned(
            input,
            "`ToRow` can only be derived on structs",
        ));
    };
    let Fields::Named(named) = &data_struct.fields else {
        return Err(syn::Error::new_spanned(
            input,
            "`ToRow` requires a struct with named fields",
        ));
    };

    let container = parse_container_args(&input.attrs)?;
    let crate_path = &container.crate_path;
    let ident = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let mut setters = Vec::with_capacity(named.named.len());
    for field in &named.named {
        let field_ident = field
            .ident
            .as_ref()
            .ok_or_else(|| syn::Error::new_spanned(field, "expected named field"))?;
        let args = parse_field_args(&field.attrs)?;
        if args.skip {
            continue;
        }
        let col_name = args.rename.unwrap_or_else(|| {
            let name = field_ident.to_string();
            if model {
                name.trim_start_matches("r#").to_owned()
            } else {
                name
            }
        });
        let span = field.span();
        let cast = if model {
            field
                .attrs
                .iter()
                .find(|attr| attr.path().is_ident("__model_cast"))
                .map(syn::Attribute::parse_args::<syn::Type>)
                .transpose()?
        } else {
            None
        };
        if let Some(wire) = cast {
            let field_ty = &field.ty;
            let setter = quote_spanned! { span =>
                row = row.set(#col_name, <#field_ty as ::core::convert::Into<#wire>>::into(
                    ::core::clone::Clone::clone(&self.#field_ident)));
            };
            setters.push(if args.skip_if_none {
                quote_spanned! { span => if self.#field_ident.is_some() { #setter } }
            } else {
                setter
            });
            continue;
        }
        if args.skip_if_none {
            setters.push(quote_spanned! { span =>
                if let ::core::option::Option::Some(ref value) = self.#field_ident {
                    row = row.set(#col_name, ::core::clone::Clone::clone(value));
                }
            });
        } else {
            setters.push(quote_spanned! { span =>
                row = row.set(#col_name, ::core::clone::Clone::clone(&self.#field_ident));
            });
        }
    }

    let capacity = setters.len();
    Ok(quote! {
        impl #impl_generics #crate_path::query::ToRow for #ident #ty_generics #where_clause {
            #[allow(clippy::clone_on_copy)]
            fn to_named_row(&self) -> #crate_path::query::NamedRow {
                let mut row = #crate_path::query::NamedRow::with_capacity(#capacity);
                #(#setters)*
                row
            }
        }
    })
}

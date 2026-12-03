use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::{
    Expr, Ident, LitStr, Path, Token,
    parse::{Parse, ParseStream},
};

struct SqlInput {
    crate_path: Path,
    template: LitStr,
}

impl Parse for SqlInput {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut crate_path: Path = syn::parse_quote!(::neotales_dbapi);
        if input.peek(Token![crate]) {
            let _: Token![crate] = input.parse()?;
            let _: Token![=] = input.parse()?;
            crate_path = input.parse()?;
            let _: Token![,] = input.parse()?;
        } else if input.peek(Ident) {
            let key: Ident = input.parse()?;
            return Err(syn::Error::new_spanned(
                key,
                "expected `sql!(\"...\")` or `sql!(crate = path, \"...\")`",
            ));
        }
        let template: LitStr = input.parse()?;
        if !input.is_empty() {
            return Err(input.error("unexpected trailing tokens in `sql!` invocation"));
        }
        Ok(Self {
            crate_path,
            template,
        })
    }
}

enum Segment {
    Text(String),
    Param(Expr),
    List(Expr),
}

fn push_text(segments: &mut Vec<Segment>, text: String) {
    if text.is_empty() {
        return;
    }
    if let Some(Segment::Text(prev)) = segments.last_mut() {
        prev.push_str(&text);
    } else {
        segments.push(Segment::Text(text));
    }
}

fn parse_template(template: &str, span: Span) -> syn::Result<Vec<Segment>> {
    let mut segments = Vec::new();
    let mut literal = String::new();
    let mut chars = template.char_indices().peekable();

    while let Some((_, ch)) = chars.next() {
        match ch {
            '{' => {
                if let Some(&(_, '{')) = chars.peek() {
                    chars.next();
                    literal.push('{');
                    continue;
                }
                push_text(&mut segments, std::mem::take(&mut literal));
                let mut inner = String::new();
                let mut depth = 1usize;
                let mut closed = false;
                for (_, next_ch) in chars.by_ref() {
                    if next_ch == '{' {
                        depth += 1;
                        inner.push(next_ch);
                    } else if next_ch == '}' {
                        depth -= 1;
                        if depth == 0 {
                            closed = true;
                            break;
                        }
                        inner.push(next_ch);
                    } else {
                        inner.push(next_ch);
                    }
                }
                if !closed {
                    return Err(syn::Error::new(
                        span,
                        "unclosed `{` placeholder in `sql!` template",
                    ));
                }
                let trimmed = inner.trim();
                if trimmed.is_empty() {
                    return Err(syn::Error::new(
                        span,
                        "empty `{}` placeholder in `sql!`; provide an expression",
                    ));
                }
                if let Some(rest) = trimmed.strip_prefix("...") {
                    let list_expr = rest.trim();
                    if list_expr.is_empty() {
                        return Err(syn::Error::new(
                            span,
                            "empty `{...}` list placeholder in `sql!`; provide an iterable expression",
                        ));
                    }
                    let expr: Expr = syn::parse_str(list_expr)
                        .map_err(|err| syn::Error::new(span, err.to_string()))?;
                    segments.push(Segment::List(expr));
                } else {
                    let expr: Expr = syn::parse_str(trimmed)
                        .map_err(|err| syn::Error::new(span, err.to_string()))?;
                    segments.push(Segment::Param(expr));
                }
            }
            '}' => {
                if let Some(&(_, '}')) = chars.peek() {
                    chars.next();
                    literal.push('}');
                } else {
                    return Err(syn::Error::new(
                        span,
                        "unmatched `}` in `sql!` template (escape literal braces with `}}`)",
                    ));
                }
            }
            other => literal.push(other),
        }
    }
    push_text(&mut segments, literal);
    Ok(segments)
}

pub(crate) fn expand(input: TokenStream) -> syn::Result<TokenStream> {
    let parsed: SqlInput = syn::parse2(input)?;
    let crate_path = &parsed.crate_path;
    let span = parsed.template.span();
    let segments = parse_template(&parsed.template.value(), span)?;

    let encoded: Vec<TokenStream> = segments
        .into_iter()
        .map(|segment| match segment {
            Segment::Text(text) => {
                let lit = LitStr::new(&text, span);
                quote! { #crate_path::query::SqlSegment::Text(#lit) }
            }
            Segment::Param(expr) => {
                quote! { #crate_path::query::SqlSegment::from_param(#expr) }
            }
            Segment::List(expr) => {
                quote! { #crate_path::query::SqlSegment::from_list(#expr) }
            }
        })
        .collect();

    Ok(quote! {
        #crate_path::query::SqlQuery::from_segments(::std::vec![#(#encoded),*])
    })
}

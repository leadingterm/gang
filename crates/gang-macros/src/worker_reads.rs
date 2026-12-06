//! `#[derive(WorkerReads)]`: what a worker reads of each key of a configuration section.

use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::ext::IdentExt;
use syn::meta::ParseNestedMeta;
use syn::spanned::Spanned;
use syn::{Attribute, Data, DeriveInput, Field, Fields, LitStr, Token, Type};

/// What `#[worker_reads(..)]` classifies a key as.
enum Classification {
    Worker,
    Controller(LitStr),
    Nested,
}

/// One `#[worker_reads(..)]` argument, with the attribute's span for diagnostics.
struct Directive {
    classification: Classification,
    span: Span,
}

fn is_worker_reads(attribute: &Attribute) -> bool {
    attribute.path().is_ident("worker_reads")
}

fn is_serde(attribute: &Attribute) -> bool {
    attribute.path().is_ident("serde")
}

/// Parses the one directive of a `#[worker_reads(..)]` attribute.
fn parse_directive(attribute: &Attribute) -> syn::Result<Directive> {
    let mut classification = None;
    attribute.parse_nested_meta(|meta| {
        if classification.is_some() {
            return Err(meta.error("a `#[worker_reads]` attribute takes one classification"));
        }
        classification = Some(if meta.path.is_ident("worker") {
            Classification::Worker
        } else if meta.path.is_ident("nested") {
            Classification::Nested
        } else if meta.path.is_ident("controller") {
            let why: LitStr = meta.value()?.parse().map_err(|error| {
                syn::Error::new(
                    error.span(),
                    "`controller` needs the consumer as a string: `controller = \"why\"`",
                )
            })?;
            if why.value().trim().is_empty() {
                return Err(syn::Error::new(why.span(), "`controller` needs a reason"));
            }
            Classification::Controller(why)
        } else {
            return Err(meta.error("expected `worker`, `controller = \"why\"` or `nested`"));
        });
        Ok(())
    })?;
    let classification = classification.ok_or_else(|| {
        syn::Error::new(
            attribute.span(),
            "expected `worker`, `controller = \"why\"` or `nested`",
        )
    })?;
    Ok(Directive {
        classification,
        span: attribute.span(),
    })
}

/// Skips the value of an argument this derive does not interpret.
fn skip_argument(meta: &ParseNestedMeta<'_>) -> syn::Result<()> {
    if meta.input.peek(Token![=]) {
        meta.value()?.parse::<syn::Expr>()?;
    } else if meta.input.peek(syn::token::Paren) {
        let arguments;
        syn::parenthesized!(arguments in meta.input);
        arguments.parse::<TokenStream>()?;
    }
    Ok(())
}

/// The `#[serde(..)]` arguments the key names depend on, rejected when they would make the
/// declared key differ from the key in the file; returns the renamed key.
fn serde_key(attributes: &[Attribute]) -> syn::Result<Option<String>> {
    let mut rename = None;
    for attribute in attributes.iter().filter(|attribute| is_serde(attribute)) {
        attribute.parse_nested_meta(|meta| {
            let path = &meta.path;
            if path.is_ident("rename") {
                if !meta.input.peek(Token![=]) {
                    return Err(meta.error("use `#[serde(rename = \"..\")]`, one name for both directions"));
                }
                let name: LitStr = meta.value()?.parse()?;
                rename = Some(name.value());
                return Ok(());
            }
            if path.is_ident("flatten")
                || path.is_ident("skip")
                || path.is_ident("skip_serializing")
                || path.is_ident("skip_deserializing")
            {
                return Err(meta.error(
                    "`WorkerReads` cannot classify a key that is flattened or skipped",
                ));
            }
            skip_argument(&meta)
        })?;
    }
    Ok(rename)
}

/// Rejects the container-level `#[serde(..)]` arguments that rename every key.
fn reject_container_renames(attributes: &[Attribute]) -> syn::Result<()> {
    for attribute in attributes.iter().filter(|attribute| is_serde(attribute)) {
        attribute.parse_nested_meta(|meta| {
            if meta.path.is_ident("rename_all") {
                return Err(meta.error(
                    "`WorkerReads` needs the written key of every field: rename each field with `#[serde(rename = \"..\")]` instead of `rename_all`",
                ));
            }
            skip_argument(&meta)
        })?;
    }
    Ok(())
}

/// The one classification of a field.
fn field_directive(field: &Field) -> syn::Result<Directive> {
    let mut found = field
        .attrs
        .iter()
        .filter(|attribute| is_worker_reads(attribute));
    let Some(first) = found.next() else {
        return Err(syn::Error::new(
            field.span(),
            "classify this field with `#[worker_reads(worker)]`, `#[worker_reads(controller = \"why\")]` or `#[worker_reads(nested)]`",
        ));
    };
    if let Some(duplicate) = found.next() {
        return Err(syn::Error::new(
            duplicate.span(),
            "a field carries exactly one `#[worker_reads(..)]` attribute",
        ));
    }
    parse_directive(first)
}

/// The struct-level `#[worker_reads(controller = "why")]`, when present.
fn struct_controller(attributes: &[Attribute]) -> syn::Result<Option<LitStr>> {
    let mut found = attributes
        .iter()
        .filter(|attribute| is_worker_reads(attribute));
    let Some(first) = found.next() else {
        return Ok(None);
    };
    if let Some(duplicate) = found.next() {
        return Err(syn::Error::new(
            duplicate.span(),
            "a struct carries at most one `#[worker_reads(..)]` attribute",
        ));
    }
    match parse_directive(first)?.classification {
        Classification::Controller(why) => Ok(Some(why)),
        Classification::Worker | Classification::Nested => Err(syn::Error::new(
            first.span(),
            "only `#[worker_reads(controller = \"why\")]` goes on the struct; classify fields otherwise",
        )),
    }
}

/// The key and classification of one field, as the `WorkerField` expression.
fn field_entry(field: &Field, whole_struct: Option<&LitStr>) -> syn::Result<TokenStream> {
    let ident = field
        .ident
        .as_ref()
        .ok_or_else(|| syn::Error::new(field.span(), "WorkerReads needs named fields"))?;
    let key = serde_key(&field.attrs)?.unwrap_or_else(|| ident.unraw().to_string());
    let classification = if let Some(why) = whole_struct {
        if let Some(attribute) = field.attrs.iter().find(|attribute| is_worker_reads(attribute)) {
            return Err(syn::Error::new(
                attribute.span(),
                "the struct is classified `controller`, so its fields carry no `#[worker_reads(..)]`",
            ));
        }
        Classification::Controller(why.clone())
    } else {
        field_directive(field)?.classification
    };
    let kind = match classification {
        Classification::Worker => quote! { ::gang_types::ReadKind::Worker },
        Classification::Controller(why) => {
            quote! { ::gang_types::ReadKind::Controller { why: #why } }
        }
        Classification::Nested => {
            let ty: &Type = &field.ty;
            quote! {
                ::gang_types::ReadKind::Nested(
                    <#ty as ::gang_types::WorkerReads>::FIELDS
                )
            }
        }
    };
    Ok(quote! { ::gang_types::WorkerField { key: #key, kind: #kind } })
}

pub fn expand(input: TokenStream) -> syn::Result<TokenStream> {
    let input: DeriveInput = syn::parse2(input)?;
    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new(
            input.ident.span(),
            "WorkerReads derives on structs with named fields",
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new(
            input.ident.span(),
            "WorkerReads derives on structs with named fields",
        ));
    };
    reject_container_renames(&input.attrs)?;
    let whole_struct = struct_controller(&input.attrs)?;
    let entries = fields
        .named
        .iter()
        .map(|field| field_entry(field, whole_struct.as_ref()))
        .collect::<syn::Result<Vec<_>>>()?;
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    Ok(quote! {
        impl #impl_generics ::gang_types::WorkerReads for #name #ty_generics #where_clause {
            const FIELDS: &'static [::gang_types::WorkerField] = &[ #(#entries,)* ];
        }
    })
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::*;

    fn rejection(input: TokenStream) -> String {
        expand(input)
            .expect_err("expansion is rejected")
            .to_string()
    }

    fn expanded(input: TokenStream) -> String {
        expand(input).expect("expansion is accepted").to_string()
    }

    #[test]
    fn rejects_an_unclassified_field() {
        let input = quote! { struct S { #[worker_reads(worker)] a: u8, b: u8 } };
        assert!(rejection(input).contains("classify this field"));
    }

    #[test]
    fn rejects_a_duplicate_classification() {
        let input = quote! {
            struct S { #[worker_reads(worker)] #[worker_reads(nested)] a: u8 }
        };
        assert!(rejection(input).contains("exactly one"));
        let input = quote! { struct S { #[worker_reads(worker, nested)] a: u8 } };
        assert!(rejection(input).contains("takes one classification"));
    }

    #[test]
    fn rejects_a_controller_without_a_reason() {
        let input = quote! { struct S { #[worker_reads(controller)] a: u8 } };
        assert!(rejection(input).contains("controller = \"why\""));
        let input = quote! { struct S { #[worker_reads(controller = " ")] a: u8 } };
        assert!(rejection(input).contains("needs a reason"));
    }

    #[test]
    fn rejects_unknown_classification() {
        let input = quote! { struct S { #[worker_reads(both)] a: u8 } };
        assert!(rejection(input).contains("expected `worker`"));
    }

    #[test]
    fn struct_level_controller_forbids_field_attributes() {
        let input = quote! {
            #[worker_reads(controller = "x")]
            struct S { #[worker_reads(worker)] a: u8 }
        };
        assert!(rejection(input).contains("carry no"));
    }

    #[test]
    fn struct_level_accepts_only_controller() {
        let input = quote! { #[worker_reads(worker)] struct S { a: u8 } };
        assert!(rejection(input).contains("only `#[worker_reads(controller"));
    }

    #[test]
    fn rejects_flatten_skip_and_rename_all() {
        for argument in ["flatten", "skip", "skip_serializing", "skip_deserializing"] {
            let argument: TokenStream = argument.parse().expect("tokens");
            let input = quote! {
                struct S { #[serde(#argument)] #[worker_reads(worker)] a: u8 }
            };
            assert!(rejection(input).contains("flattened or skipped"), "{argument}");
        }
        let input = quote! {
            #[serde(rename_all = "kebab-case")]
            struct S { #[worker_reads(worker)] a: u8 }
        };
        assert!(rejection(input).contains("rename_all"));
    }

    #[test]
    fn rejects_non_structs_and_unnamed_fields() {
        assert!(rejection(quote! { enum E { A } }).contains("named fields"));
        assert!(rejection(quote! { struct S(u8); }).contains("named fields"));
        assert!(rejection(quote! { struct S; }).contains("named fields"));
    }

    #[test]
    fn other_serde_arguments_are_ignored() {
        let output = expanded(quote! {
            struct S {
                #[serde(default, with = "x", skip_serializing_if = "Option::is_none")]
                #[worker_reads(worker)]
                a: u8,
            }
        });
        assert!(output.contains("key : \"a\""), "{output}");
    }

    #[test]
    fn the_key_is_the_serde_rename_else_the_unraw_name() {
        let output = expanded(quote! {
            struct S {
                #[serde(rename = "b-c")]
                #[worker_reads(worker)]
                b: u8,
                #[worker_reads(worker)]
                r#type: u8,
            }
        });
        assert!(output.contains("key : \"b-c\""), "{output}");
        assert!(output.contains("key : \"type\""), "{output}");
    }
}

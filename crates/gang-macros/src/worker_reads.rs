//! `#[derive(WorkerReads)]`: what a worker reads of each key of a configuration section.

use proc_macro2::TokenStream;
use quote::quote;
use syn::ext::IdentExt;
use syn::meta::ParseNestedMeta;
use syn::spanned::Spanned;
use syn::{Attribute, Data, DeriveInput, Field, Fields, LitStr, Token, Type};

/// What `#[worker_reads(..)]` classifies a key as.
enum Classification {
    Worker,
    Controller(LitStr),
    /// A section with its own classification; `presence` marks that its presence alone matters.
    Nested {
        presence: bool,
    },
}

fn is_worker_reads(attribute: &Attribute) -> bool {
    attribute.path().is_ident("worker_reads")
}

fn is_serde(attribute: &Attribute) -> bool {
    attribute.path().is_ident("serde")
}

const EXPECTED: &str = "expected `worker`, `controller = \"why\"`, `nested` or `nested, presence`";

/// Parses the classification of a `#[worker_reads(..)]` attribute.
fn parse_classification(attribute: &Attribute) -> syn::Result<Classification> {
    let mut classification = None;
    let mut presence = false;
    attribute.parse_nested_meta(|meta| {
        if meta.path.is_ident("presence") {
            if presence {
                return Err(meta.error("`presence` is given once"));
            }
            presence = true;
            return Ok(());
        }
        if classification.is_some() {
            return Err(meta.error("a `#[worker_reads]` attribute takes one classification"));
        }
        classification = Some(if meta.path.is_ident("worker") {
            Classification::Worker
        } else if meta.path.is_ident("nested") {
            Classification::Nested { presence: false }
        } else if meta.path.is_ident("controller") {
            let why: LitStr = meta
                .value()
                .and_then(syn::parse::ParseBuffer::parse)
                .map_err(|error| {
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
            return Err(meta.error(EXPECTED));
        });
        Ok(())
    })?;
    match (classification, presence) {
        (Some(Classification::Nested { .. }), true) => Ok(Classification::Nested { presence }),
        (Some(_) | None, true) => Err(syn::Error::new(
            attribute.span(),
            "`presence` is only valid with `nested`",
        )),
        (Some(classification), false) => Ok(classification),
        (None, false) => Err(syn::Error::new(attribute.span(), EXPECTED)),
    }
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
                    return Err(meta.error(
                        "use `#[serde(rename = \"..\")]`, one name for both directions",
                    ));
                }
                let name: LitStr = meta.value()?.parse()?;
                rename = Some(name.value());
                return Ok(());
            }
            if path.is_ident("alias") {
                return Err(meta.error(
                    "`WorkerReads` cannot classify a key with an alias: the file may then use either name",
                ));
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

/// Rejects the container-level `#[serde(..)]` arguments that change the keys of the fields.
/// `try_from`, `from`, `into` and `transparent` read another shape, which matters only when the
/// keys are classified field by field: a struct classified `controller` as a whole names no key.
fn reject_container_serde(attributes: &[Attribute], whole_struct: bool) -> syn::Result<()> {
    for attribute in attributes.iter().filter(|attribute| is_serde(attribute)) {
        attribute.parse_nested_meta(|meta| {
            let other_shape = meta.path.is_ident("try_from")
                || meta.path.is_ident("from")
                || meta.path.is_ident("into");
            if other_shape && !whole_struct {
                return Err(meta.error(
                    "`WorkerReads` needs the struct's own fields to be the keys of the file: `try_from`, `from` and `into` read another shape",
                ));
            }
            if meta.path.is_ident("transparent") && !whole_struct {
                return Err(meta.error(
                    "`WorkerReads` cannot classify a transparent struct: the file holds its one field's value, not a table of keys",
                ));
            }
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
fn field_classification(field: &Field) -> syn::Result<Classification> {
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
    parse_classification(first)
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
    match parse_classification(first)? {
        Classification::Controller(why) => Ok(Some(why)),
        Classification::Worker | Classification::Nested { .. } => Err(syn::Error::new(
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
        if let Some(attribute) = field
            .attrs
            .iter()
            .find(|attribute| is_worker_reads(attribute))
        {
            return Err(syn::Error::new(
                attribute.span(),
                "the struct is classified `controller`, so its fields carry no `#[worker_reads(..)]`",
            ));
        }
        Classification::Controller(why.clone())
    } else {
        field_classification(field)?
    };
    let kind = match classification {
        Classification::Worker => quote! { ::gang_types::ReadKind::Worker },
        Classification::Controller(why) => {
            quote! { ::gang_types::ReadKind::Controller { why: #why } }
        }
        Classification::Nested { presence } => {
            let ty: &Type = &field.ty;
            quote! {
                ::gang_types::ReadKind::Nested {
                    fields: <#ty as ::gang_types::WorkerReads>::FIELDS,
                    presence: #presence,
                }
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
    let whole_struct = struct_controller(&input.attrs)?;
    reject_container_serde(&input.attrs, whole_struct.is_some())?;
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
    fn presence_goes_with_nested_only() {
        let output = expanded(quote! {
            struct S {
                #[worker_reads(nested, presence)] a: Inner,
                #[worker_reads(presence, nested)] b: Inner,
            }
        });
        assert_eq!(output.matches("presence : true").count(), 2, "{output}");
        let input = quote! { struct S { #[worker_reads(worker, presence)] a: u8 } };
        assert!(rejection(input).contains("only valid with `nested`"));
        let input = quote! { struct S { #[worker_reads(presence)] a: u8 } };
        assert!(rejection(input).contains("only valid with"));
        let input = quote! { struct S { #[worker_reads(nested, presence, presence)] a: Inner } };
        assert!(rejection(input).contains("given once"));
    }

    #[test]
    fn nested_without_presence_is_not_presence_significant() {
        let output = expanded(quote! { struct S { #[worker_reads(nested)] a: Inner } });
        assert!(output.contains("presence : false"), "{output}");
    }

    #[test]
    fn rejects_keys_that_serde_reads_differently() {
        let input = quote! { struct S { #[serde(alias = "x")] #[worker_reads(worker)] a: u8 } };
        assert!(rejection(input).contains("alias"));
        for argument in ["try_from = \"X\"", "from = \"X\"", "into = \"X\""] {
            let argument: TokenStream = argument.parse().expect("tokens");
            let input = quote! {
                #[serde(#argument)]
                struct S { #[worker_reads(worker)] a: u8 }
            };
            assert!(rejection(input).contains("another shape"), "{argument}");
        }
    }

    #[test]
    fn rejects_transparent_structs() {
        let input = quote! {
            #[serde(transparent)]
            struct S { #[worker_reads(worker)] a: u8 }
        };
        assert!(rejection(input).contains("transparent"));
        let output = expanded(quote! {
            #[serde(transparent)]
            #[worker_reads(controller = "x")]
            struct S { a: u8 }
        });
        assert!(output.contains("Controller"), "{output}");
    }

    #[test]
    fn a_controller_struct_may_read_another_shape() {
        let output = expanded(quote! {
            #[serde(try_from = "Raw", into = "Raw")]
            #[worker_reads(controller = "x")]
            struct S { a: u8 }
        });
        assert!(output.contains("Controller"), "{output}");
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
            assert!(
                rejection(input).contains("flattened or skipped"),
                "{argument}"
            );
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

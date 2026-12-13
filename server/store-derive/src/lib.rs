//! `#[derive(Record)]`: implements the store's record traits for a struct.
//!
//! The macro is a string-shuffler: it emits the trait impls a record type would otherwise write by
//! hand ([`PrimaryKey`] with `record_type` emitted ONCE, `PrimaryKeyDefinition`, `CodecDefinition`),
//! plus the `DescribeRecord` bridge, a typed `key(..)` primary-key builder, and a `#[cfg(test)]`
//! assertion that every schema revision parses as Avro. Schemas are VALIDATED, never generated.
//! Everything outside the small attribute surface is hand-written `describe()`.
//!
//! Attribute surface (deliberately small):
//! - `#[record(crate = "path")]` (container, optional): override the default API root
//!   `::bloom_fs_store` (the crate whose traits the generated code implements).
//! - `#[record(codec = avro | self_describing)]` (container, default `avro`).
//! - `#[record(schema = "path.avsc")]` (container): the current writer schema (`since`/`writer_from`
//!   both `1`), or the lineage form `#[record(schema(path = "..", since = N, writer_from = M))]`,
//!   repeatable (`writer_from` defaults to `since`; `writer_from = never` declares a reader-only
//!   revision that resolves historical rows and is never the writer).
//! - `#[record(pk)]` (field): a primary-key component, in declaration order.
//! - `#[record(pk(with = path))]` (field): a primary-key component transformed by `path`, a
//!   function taking `FieldType` and returning a key element.
//!
//! Indexes use a uniform `type = ..` selector plus an optional `name = ".."` (else the name is
//! derived, so a derived index can keep an existing index name):
//! - field-level, on the field being indexed:
//!   - `#[record(index(type = value))]`: a value index on that field.
//!   - `#[record(index(type = fan_out))]`: a fan-out value index over a repeated field.
//! - container-level, on the struct:
//!   - `#[record(index(type = composite, fields(a, nested(b, c), ..)))]`: a composite value index
//!     over its components (each a field name or a `nested(a, b, ..)` path).
//!   - `#[record(index(type = nested, path(a, b, ..)))]`: a single value index over a nested path.
//!
//! [`Record`] emits code against `::bloom_fs_store` by default; `#[record(crate = "path")]` selects
//! another absolute root.
//! Both forms remain valid inside the generated nested schema-test module.

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::spanned::Spanned;
use syn::{Data, DeriveInput, Fields, Ident, LitInt, LitStr, Path, Type};

/// Derive the store record impls for a struct. See the crate docs for the attribute surface.
#[proc_macro_derive(Record, attributes(record))]
pub fn derive_record(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as DeriveInput);
    expand(&input).unwrap_or_else(syn::Error::into_compile_error).into()
}

/// One schema revision from the attribute surface.
struct SchemaRevisionAttr {
    path: LitStr,
    since: u64,
    /// `None` is a reader-only revision (`writer_from = never`).
    writer_from: Option<u64>,
}

/// The codec choice.
enum Codec {
    Avro,
    SelfDescribing,
}

/// A primary-key field: its accessor ident, type, and optional tuple component transform.
struct PkField {
    ident: Ident,
    ty: Type,
    transform: Option<Path>,
}

/// One component of a container index: a flat field, or a nested path into a sub-record.
enum IndexComponent {
    Field(String),
    Nested(Vec<String>),
}

/// A field-level index (`index(type = value | fan_out, name = "..")`), attached to the field it
/// indexes, with an optional explicit name (else the constructor's canonical name).
struct FieldIndex {
    field: String,
    kind: FieldIndexKind,
    name: Option<String>,
}

enum FieldIndexKind {
    Value,
    FanOut,
}

/// A container-level (struct) index, with an optional explicit name (else a name is derived).
enum ContainerIndex {
    /// A single value index over a nested path: `index(type = nested, path(a, b, ..))`.
    Nested { path: Vec<String>, name: Option<String> },
    /// A composite value index: `index(type = composite, fields(a, nested(b, c), ..))`.
    Composite {
        components: Vec<IndexComponent>,
        name: Option<String>,
    },
}

// One cohesive pass: parse the container + field attributes, then emit the impls in a single
// `quote!`. Splitting it would scatter the emitted shape across helpers for no clarity gain.
#[allow(clippy::too_many_lines)]
fn expand(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let ident = &input.ident;
    let record_type = ident.to_string();

    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new(input.span(), "#[derive(Record)] only supports structs"));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new(
            data.fields.span(),
            "#[derive(Record)] requires named fields",
        ));
    };

    // --- container attributes ---
    let mut codec = Codec::Avro;
    let mut crate_override: Option<Path> = None;
    let mut schemas: Vec<SchemaRevisionAttr> = Vec::new();
    let mut container_indexes: Vec<ContainerIndex> = Vec::new();
    for attr in &input.attrs {
        if !attr.path().is_ident("record") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("crate") {
                if crate_override.is_some() {
                    return Err(meta.error("`crate` may be specified only once"));
                }
                crate_override = Some(parse_crate_override(&meta)?);
            } else if meta.path.is_ident("codec") {
                let value: Ident = meta.value()?.parse()?;
                codec = match value.to_string().as_str() {
                    "avro" => Codec::Avro,
                    "self_describing" => Codec::SelfDescribing,
                    _ => return Err(meta.error("codec must be `avro` or `self_describing`")),
                };
            } else if meta.path.is_ident("schema") {
                schemas.push(parse_schema(&meta)?);
            } else if meta.path.is_ident("index") {
                container_indexes.push(parse_container_index(&meta)?);
            } else {
                return Err(meta.error("unknown `record` attribute"));
            }
            Ok(())
        })?;
    }

    if schemas.is_empty() {
        return Err(syn::Error::new(
            input.span(),
            "#[derive(Record)] requires a `#[record(schema = \"..\")]` (or schema lineage)",
        ));
    }

    // --- field attributes ---
    let mut pk_fields: Vec<PkField> = Vec::new();
    let mut field_indexes: Vec<FieldIndex> = Vec::new();
    for field in &fields.named {
        let Some(field_ident) = field.ident.clone() else {
            return Err(syn::Error::new_spanned(field, "#[derive(Record)] needs named fields"));
        };
        for attr in &field.attrs {
            if !attr.path().is_ident("record") {
                continue;
            }
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("pk") {
                    pk_fields.push(PkField {
                        ident: field_ident.clone(),
                        ty: field.ty.clone(),
                        transform: parse_primary_key_transform(&meta)?,
                    });
                } else if meta.path.is_ident("index") {
                    field_indexes.push(parse_field_index(&meta, &field_ident.to_string())?);
                } else {
                    return Err(meta.error("unknown field `record` attribute"));
                }
                Ok(())
            })?;
        }
    }

    if pk_fields.is_empty() {
        return Err(syn::Error::new(
            input.span(),
            "#[derive(Record)] requires at least one `#[record(pk)]` field",
        ));
    }

    let (record_root, schema_helper) = match crate_override {
        Some(crate_path) => {
            let crate_path = absolute_path(crate_path)?;
            (quote!(#crate_path), quote!(#crate_path::__record_derive))
        }
        None => (quote!(::bloom_fs_store), quote!(::bloom_fs_store::__record_derive)),
    };

    // --- derived facts ---
    let pk_idents: Vec<&Ident> = pk_fields.iter().map(|f| &f.ident).collect();
    let pk_types: Vec<&Type> = pk_fields.iter().map(|f| &f.ty).collect();
    let instance_pk_components = pk_fields.iter().map(|field| {
        let ident = &field.ident;
        if let Some(transform) = &field.transform {
            quote! { #transform(self.#ident.clone()) }
        } else {
            quote! { self.#ident.clone() }
        }
    });
    let typed_pk_components = pk_fields.iter().map(|field| {
        let ident = &field.ident;
        if let Some(transform) = &field.transform {
            quote! { #transform(#ident) }
        } else {
            quote! { #ident }
        }
    });
    let pk_names: Vec<String> = pk_idents.iter().map(ToString::to_string).collect();
    let pk_length = pk_fields.len();

    // The type is born at the earliest revision; its current reader schema is the newest revision
    // (a writer revision outranks a reader-only one added at the same generation, matching the
    // metadata's `reader_at`).
    let type_added_in = schemas.iter().map(|s| s.since).min().unwrap_or(1);
    let current_schema = schemas
        .iter()
        .max_by_key(|s| (s.since, s.writer_from))
        .ok_or_else(|| syn::Error::new_spanned(&input.ident, "#[derive(Record)] needs at least one schema"))?;
    let current_path = &current_schema.path;

    let codec_expr = match codec {
        Codec::Avro => quote! {
            #record_root::CodecKind::Avro { schema: include_str!(#current_path) }
        },
        Codec::SelfDescribing => quote! {
            #record_root::CodecKind::SelfDescribingAvro { schema: include_str!(#current_path) }
        },
    };

    // describe(): schema lineage + field/container indexes, all at the type's generation.
    let schema_revisions = schemas.iter().map(|s| {
        let path = &s.path;
        let since = s.since;
        if let Some(writer_from) = s.writer_from {
            quote! {
                .with_schema(#record_root::SchemaRevision::new(
                    include_str!(#path),
                    #record_root::ModelGeneration(#since),
                    #record_root::ModelGeneration(#writer_from),
                ))
            }
        } else {
            quote! {
                .with_schema(#record_root::SchemaRevision::reader_only(
                    include_str!(#path),
                    #record_root::ModelGeneration(#since),
                ))
            }
        }
    });
    let index_tokens = field_indexes
        .iter()
        .map(|idx| field_index_tokens(idx, &record_type, type_added_in, &record_root))
        .chain(
            container_indexes
                .iter()
                .map(|idx| container_index_tokens(idx, &record_type, type_added_in, &record_root)),
        );

    // #[cfg(test)] schema validation (schemas are validated, never generated).
    let schema_paths = schemas.iter().map(|s| &s.path);
    let test_mod = format_ident!("__record_derive_{}_schema_tests", ident.to_string().to_lowercase());

    Ok(quote! {
        impl #record_root::PrimaryKey for #ident {
            #[tracing::instrument(skip_all)]
            fn get_record_type() -> ::core::result::Result<::std::string::String, #record_root::RecordError> {
                ::core::result::Result::Ok(#record_type.to_string())
            }
            #[tracing::instrument(skip_all)]
            fn get_primary_key(&self) -> ::core::result::Result<::std::vec::Vec<#record_root::ElementOwned>, #record_root::RecordError> {
                #record_root::format_primary_key((#(#instance_pk_components,)*))
            }
            #[tracing::instrument(skip_all)]
            fn get_primary_length() -> usize {
                #pk_length
            }
        }

        impl #record_root::PrimaryKeyDefinition for #ident {
            #[tracing::instrument(skip_all)]
            fn get_definition() -> ::core::result::Result<::std::vec::Vec<::std::string::String>, #record_root::RecordError> {
                ::core::result::Result::Ok(vec![#(#pk_names.to_string()),*])
            }
        }

        impl #record_root::CodecDefinition for #ident {
            #[tracing::instrument(skip_all)]
            fn get_codec_info() -> #record_root::CodecKind {
                #codec_expr
            }
        }

        impl #record_root::DescribeRecord for #ident {
            #[tracing::instrument(skip_all)]
            fn describe() -> #record_root::RecordType {
                #record_root::RecordType::new(
                    #record_type,
                    vec![#(#pk_names.to_string()),*],
                    #record_root::ModelGeneration(#type_added_in),
                )
                #(#schema_revisions)*
                #(#index_tokens)*
            }
        }

        impl #ident {
            /// Build the packed primary key from its components, without a record instance.
            #[tracing::instrument(skip_all)]
            pub fn key(#(#pk_idents: #pk_types),*) -> ::core::result::Result<::std::vec::Vec<#record_root::ElementOwned>, #record_root::RecordError> {
                #record_root::format_primary_key((#(#typed_pk_components,)*))
            }
        }

        #[cfg(test)]
        mod #test_mod {
            #[test]
            fn schema_revisions_are_valid_avro() {
                #(
                    assert!(
                        #schema_helper::encode_schema(include_str!(#schema_paths)).is_ok(),
                        "schema does not parse as Avro: {}",
                        #schema_paths,
                    );
                )*
            }
        }
    })
}

/// Parse the explicit lower-level API root from `#[record(crate = "path")]`.
fn parse_crate_override(meta: &syn::meta::ParseNestedMeta) -> syn::Result<Path> {
    let value: LitStr = meta.value()?.parse()?;
    syn::parse_str(&value.value()).map_err(|error| {
        meta.error(format!(
            "`crate` must name a Rust path, for example `::bloom_fs_store`: {error}"
        ))
    })
}

/// Make an attribute-supplied API root independent of the derive site's lexical module.
fn absolute_path(mut path: Path) -> syn::Result<Path> {
    if path.segments.len() == 1
        && matches!(path.segments.first().map(|segment| &segment.ident), Some(ident) if ident == "crate" || ident == "self" || ident == "super")
    {
        return Err(syn::Error::new_spanned(
            path,
            "`crate` must name an external API root, not `crate`, `self`, or `super`",
        ));
    }
    path.leading_colon = Some(syn::token::PathSep::default());
    Ok(path)
}

/// Parse a `schema = "path"` or `schema(path = "..", since = N, writer_from = M | never)`
/// container item.
fn parse_schema(meta: &syn::meta::ParseNestedMeta) -> syn::Result<SchemaRevisionAttr> {
    if meta.input.peek(syn::Token![=]) {
        let path: LitStr = meta.value()?.parse()?;
        return Ok(SchemaRevisionAttr {
            path,
            since: 1,
            writer_from: Some(1),
        });
    }
    let mut path: Option<LitStr> = None;
    let mut since: Option<u64> = None;
    // Outer `None`: not given (defaults to `since`); inner `None`: `never` (reader-only).
    let mut writer_from: Option<Option<u64>> = None;
    meta.parse_nested_meta(|inner| {
        if inner.path.is_ident("path") {
            path = Some(inner.value()?.parse()?);
        } else if inner.path.is_ident("since") {
            since = Some(inner.value()?.parse::<LitInt>()?.base10_parse()?);
        } else if inner.path.is_ident("writer_from") {
            let value = inner.value()?;
            if value.peek(syn::Ident) {
                let word: syn::Ident = value.parse()?;
                if word != "never" {
                    return Err(inner.error("`writer_from` is a generation or `never`"));
                }
                writer_from = Some(None);
            } else {
                writer_from = Some(Some(value.parse::<LitInt>()?.base10_parse()?));
            }
        } else {
            return Err(inner.error("schema keys are `path`, `since`, `writer_from`"));
        }
        Ok(())
    })?;
    let path = path.ok_or_else(|| meta.error("schema(..) requires a `path`"))?;
    let since = since.unwrap_or(1);
    Ok(SchemaRevisionAttr {
        path,
        since,
        writer_from: writer_from.unwrap_or(Some(since)),
    })
}

/// Parse `pk` or `pk(with = path)`, where `path` transforms a field into one tuple component.
fn parse_primary_key_transform(meta: &syn::meta::ParseNestedMeta) -> syn::Result<Option<Path>> {
    if meta.input.is_empty() {
        return Ok(None);
    }

    let mut transform: Option<Path> = None;
    meta.parse_nested_meta(|inner| {
        if inner.path.is_ident("with") {
            if transform.is_some() {
                return Err(inner.error("`pk(with = ..)` accepts `with` only once"));
            }
            transform = Some(inner.value()?.parse()?);
        } else {
            return Err(inner.error("pk keys are `with`"));
        }
        Ok(())
    })?;

    transform
        .map(Some)
        .ok_or_else(|| meta.error("pk(..) requires `with = path`"))
}

/// Parse a field-level `index(type = value | fan_out, name = "..")`.
fn parse_field_index(meta: &syn::meta::ParseNestedMeta, field: &str) -> syn::Result<FieldIndex> {
    let mut kind: Option<FieldIndexKind> = None;
    let mut name: Option<String> = None;
    meta.parse_nested_meta(|inner| {
        if inner.path.is_ident("type") {
            let ty: Ident = inner.value()?.parse()?;
            kind = Some(match ty.to_string().as_str() {
                "value" => FieldIndexKind::Value,
                "fan_out" => FieldIndexKind::FanOut,
                _ => return Err(inner.error("field index `type` must be `value` or `fan_out`")),
            });
        } else if inner.path.is_ident("name") {
            name = Some(inner.value()?.parse::<LitStr>()?.value());
        } else {
            return Err(inner.error("field index keys are `type` and `name`"));
        }
        Ok(())
    })?;
    let kind = kind.ok_or_else(|| meta.error("index(..) requires `type = value | fan_out`"))?;
    Ok(FieldIndex {
        field: field.to_string(),
        kind,
        name,
    })
}

/// Parse a container-level `index(type = composite, fields(..), name = "..")` or
/// `index(type = nested, path(..), name = "..")`.
fn parse_container_index(meta: &syn::meta::ParseNestedMeta) -> syn::Result<ContainerIndex> {
    let mut ty: Option<Ident> = None;
    let mut name: Option<String> = None;
    let mut components: Option<Vec<IndexComponent>> = None;
    let mut path: Option<Vec<String>> = None;
    meta.parse_nested_meta(|inner| {
        if inner.path.is_ident("type") {
            ty = Some(inner.value()?.parse()?);
        } else if inner.path.is_ident("name") {
            name = Some(inner.value()?.parse::<LitStr>()?.value());
        } else if inner.path.is_ident("fields") {
            components = Some(parse_components(&inner)?);
        } else if inner.path.is_ident("path") {
            path = Some(parse_path(&inner)?);
        } else {
            return Err(inner.error("container index keys are `type`, `name`, `fields`, `path`"));
        }
        Ok(())
    })?;
    let ty = ty.ok_or_else(|| meta.error("index(..) requires `type = composite | nested`"))?;
    match ty.to_string().as_str() {
        "composite" => {
            let components = components.ok_or_else(|| meta.error("composite index requires `fields(..)`"))?;
            if components.len() < 2 {
                return Err(meta.error("composite index requires at least two fields"));
            }
            Ok(ContainerIndex::Composite { components, name })
        }
        "nested" => {
            let path = path.ok_or_else(|| meta.error("nested index requires `path(..)`"))?;
            Ok(ContainerIndex::Nested { path, name })
        }
        _ => Err(meta.error("container index `type` must be `composite` or `nested`")),
    }
}

/// Parse `fields(a, nested(b, c), ..)` into ordered composite components.
fn parse_components(meta: &syn::meta::ParseNestedMeta) -> syn::Result<Vec<IndexComponent>> {
    let mut components = Vec::new();
    meta.parse_nested_meta(|item| {
        if item.path.is_ident("nested") {
            components.push(IndexComponent::Nested(parse_path(&item)?));
        } else if let Some(ident) = item.path.get_ident() {
            components.push(IndexComponent::Field(ident.to_string()));
        } else {
            return Err(item.error("composite components are field names or `nested(a, b, ..)`"));
        }
        Ok(())
    })?;
    if components.is_empty() {
        return Err(meta.error("`fields(..)` lists at least one component"));
    }
    Ok(components)
}

/// Parse `path(a, b, ..)` (or `nested(a, b, ..)`) into an ordered nested path (>= 2 segments).
fn parse_path(meta: &syn::meta::ParseNestedMeta) -> syn::Result<Vec<String>> {
    let mut path = Vec::new();
    meta.parse_nested_meta(|seg| {
        let ident = seg
            .path
            .get_ident()
            .ok_or_else(|| seg.error("path segments must be field names"))?;
        path.push(ident.to_string());
        Ok(())
    })?;
    if path.len() < 2 {
        return Err(meta.error("a nested path requires at least two segments"));
    }
    Ok(path)
}

/// Emit the `.with_index(..)` call for a field-level index, honoring an explicit `name`.
fn field_index_tokens(
    idx: &FieldIndex,
    record_type: &str,
    generation: u64,
    record_root: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let field = &idx.field;
    let ctor = match idx.kind {
        FieldIndexKind::Value => quote! {
            #record_root::RecordIndex::new_index_value_on_field(
                #field.to_string(), #record_type.to_string(),
            )
        },
        FieldIndexKind::FanOut => quote! {
            #record_root::RecordIndex::new_index_value_fan_out_on_field(
                #field.to_string(), #record_type.to_string(),
            )
        },
    };
    let index_expr = match &idx.name {
        Some(name) => quote! {{
            let mut index = #ctor;
            index.name = #name.to_string();
            index
        }},
        None => ctor,
    };
    quote! {
        .with_index(#index_expr, #record_root::ModelGeneration(#generation))
    }
}

/// Emit the `.with_index(..)` call for a container-level index, honoring an explicit `name`.
fn container_index_tokens(
    idx: &ContainerIndex,
    record_type: &str,
    generation: u64,
    record_root: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    match idx {
        ContainerIndex::Nested { path, name } => {
            let name = name.clone().unwrap_or_else(|| format!("{}-value", path.join("-")));
            quote! {
                .with_index(
                    #record_root::RecordIndex {
                        name: #name.to_string(),
                        record_type: #record_type.to_string(),
                        kind: #record_root::RecordIndexKind::Value(
                            #record_root::RecordValueIndex {
                                field: #record_root::KeyExpression::Nested(
                                    vec![#(#path.to_string()),*],
                                ),
                                on_missing: #record_root::RecordOnMissingField::default(),
                            },
                        ),
                    },
                    #record_root::ModelGeneration(#generation),
                )
            }
        }
        ContainerIndex::Composite { components, name } => {
            let key_exprs = components.iter().map(|component| match component {
                IndexComponent::Field(field) => quote! {
                    #record_root::KeyExpression::Field(#field.to_string())
                },
                IndexComponent::Nested(path) => quote! {
                    #record_root::KeyExpression::Nested(vec![#(#path.to_string()),*])
                },
            });
            let name = name.clone().unwrap_or_else(|| default_composite_name(components));
            quote! {
                .with_index(
                    #record_root::RecordIndex::new_composite_value_index(
                        #name, #record_type, vec![#(#key_exprs),*],
                    ),
                    #record_root::ModelGeneration(#generation),
                )
            }
        }
    }
}

/// The derived name for a composite index without an explicit `name`: components joined by `_`,
/// each nested path flattened with `-` (the naming convention of the existing indexes).
fn default_composite_name(components: &[IndexComponent]) -> String {
    components
        .iter()
        .map(|component| match component {
            IndexComponent::Field(field) => field.clone(),
            IndexComponent::Nested(path) => path.join("-"),
        })
        .collect::<Vec<_>>()
        .join("_")
}

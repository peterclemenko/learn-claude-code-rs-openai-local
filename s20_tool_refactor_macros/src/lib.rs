//! Procedural macros for `s20_tool_refactor` typed tool inputs.
//!
//! Derives [`ToonToolInput`] descriptors, TOON parameter signatures, and
//! schema metadata from Rust input structs at compile time without global
//! mutable state or permission bypasses.

use proc_macro::TokenStream;
use quote::quote;
use syn::{
    Data, DeriveInput, Expr, Fields, GenericArgument, Lit, Meta, PathArguments, Type,
    parse_macro_input,
};

fn is_option_type(ty: &Type) -> bool {
    if let Type::Path(type_path) = ty
        && let Some(segment) = type_path.path.segments.last()
    {
        return segment.ident == "Option"
            && matches!(segment.arguments, PathArguments::AngleBracketed(ref args)
                if args.args.iter().any(|arg| matches!(arg, GenericArgument::Type(_))));
    }
    false
}

/// Derives `s20_tool_refactor::ToonToolInput` for a named-field struct.
///
/// Supports `#[tool_input(name = "...", risk = "Read|Write|High")]`:
/// - `name`: explicit tool name (defaults to the struct identifier in lowercase).
/// - `risk`: `"Read"`, `"Write"`, or `"High"` (defaults to `"Read"`).
///
/// Generates `impl s20_tool_refactor::ToonToolInput` with:
/// - `tool_name() -> &'static str`
/// - `parameters_signature() -> &'static str`
/// - `toon_signature() -> &'static str`
/// - `risk() -> s20_tool_refactor::ToolRisk`
/// - `field_names() -> &'static [&'static str]`
/// - `schema_fields() -> &'static [s20_tool_refactor::ToolSchemaField]`
#[proc_macro_derive(ToonToolInput, attributes(tool_input))]
pub fn derive_toon_tool_input(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let struct_ident = &input.ident;

    let mut tool_name_override: Option<String> = None;
    let mut risk_variant = quote!(::s20_tool_refactor::ToolRisk::Read);

    for attr in &input.attrs {
        if !attr.path().is_ident("tool_input") {
            continue;
        }
        let parsed = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                let value = meta.value()?;
                let expr: Expr = value.parse()?;
                if let Expr::Lit(expr_lit) = expr
                    && let Lit::Str(lit_str) = expr_lit.lit
                {
                    tool_name_override = Some(lit_str.value());
                    return Ok(());
                }
                return Err(meta.error("expected string literal for `name`"));
            }
            if meta.path.is_ident("risk") {
                let value = meta.value()?;
                let expr: Expr = value.parse()?;
                if let Expr::Lit(expr_lit) = expr
                    && let Lit::Str(lit_str) = expr_lit.lit
                {
                    risk_variant = match lit_str.value().as_str() {
                        "Read" | "read" => quote!(::s20_tool_refactor::ToolRisk::Read),
                        "Write" | "write" => quote!(::s20_tool_refactor::ToolRisk::Write),
                        "High" | "high" => quote!(::s20_tool_refactor::ToolRisk::High),
                        other => {
                            return Err(meta.error(format!(
                                "unknown risk '{other}'; expected Read, Write, or High"
                            )));
                        }
                    };
                    return Ok(());
                }
                return Err(meta.error("expected string literal for `risk`"));
            }
            if let Meta::NameValue(_) = meta.input.parse::<Meta>()? {
                return Err(meta.error("unsupported #[tool_input] key"));
            }
            Err(meta.error("unsupported #[tool_input] attribute"))
        });

        if let Err(err) = parsed {
            return err.to_compile_error().into();
        }
    }

    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(named) => &named.named,
            _ => {
                return syn::Error::new_spanned(
                    struct_ident,
                    "ToonToolInput can only be derived for structs with named fields",
                )
                .to_compile_error()
                .into();
            }
        },
        _ => {
            return syn::Error::new_spanned(
                struct_ident,
                "ToonToolInput can only be derived for structs",
            )
            .to_compile_error()
            .into();
        }
    };

    let mut field_names = Vec::new();
    let mut schema_entries = Vec::new();
    for field in fields {
        if let Some(ident) = field.ident.as_ref() {
            let name = ident.to_string();
            let required = !is_option_type(&field.ty);
            schema_entries.push(quote! {
                ::s20_tool_refactor::ToolSchemaField {
                    name: #name,
                    required: #required,
                }
            });
            field_names.push(name);
        }
    }

    let tool_name =
        tool_name_override.unwrap_or_else(|| struct_ident.to_string().to_ascii_lowercase());
    let joined_fields = field_names.join(",");
    let parameters_signature = format!("{tool_name}[1]{{{joined_fields}}}:");
    let field_literals: Vec<&str> = field_names.iter().map(String::as_str).collect();

    let expanded = quote! {
        impl ::s20_tool_refactor::ToonToolInput for #struct_ident {
            fn tool_name() -> &'static str {
                #tool_name
            }

            fn parameters_signature() -> &'static str {
                #parameters_signature
            }

            fn risk() -> ::s20_tool_refactor::ToolRisk {
                #risk_variant
            }

            fn field_names() -> &'static [&'static str] {
                &[#(#field_literals),*]
            }

            fn schema_fields() -> &'static [::s20_tool_refactor::ToolSchemaField] {
                &[#(#schema_entries),*]
            }
        }
    };

    expanded.into()
}

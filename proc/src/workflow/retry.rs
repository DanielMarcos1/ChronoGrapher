use crate::utils::TimeLiteral;
use crate::workflow::utils::{ArgumentParser, ValueSource, WorkflowTransform};
use proc_macro2::TokenStream as TokenStream2;
use quote::{ToTokens, TokenStreamExt, quote};
use syn::parse::discouraged::Speculative;
use syn::parse::{Parse, ParseBuffer, ParseStream};
use syn::{LitInt, Token, bracketed, parenthesized};

pub enum JitterType {
    Full,
    Equal,
    Decorrelated(ValueSource<LitInt>),
}

impl Parse for JitterType {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let value = input.parse::<syn::Ident>()?;
        match value.to_string().as_str() {
            "full" => Ok(JitterType::Full),
            "equal" => Ok(JitterType::Equal),
            "decorrelated" => {
                let content;
                parenthesized!(content in input);

                let value = content.parse()?;
                Ok(JitterType::Decorrelated(value))
            }

            _ => Err(syn::Error::new(input.span(), "Unknown jitter type")),
        }
    }
}

pub enum RetryDelay {
    Constant(ValueSource<TimeLiteral>),
    Immediate,
    Custom(Box<syn::Expr>),

    Linear {
        factor: Box<syn::Expr>,
        start: Option<Box<syn::Expr>>,
        clamp: Option<Box<syn::Expr>>,
    },

    Exponential {
        factor: Box<syn::Expr>,
        clamp: Option<ValueSource<TimeLiteral>>,
    },

    Jitter {
        jitter_type: JitterType,
        factor: Box<syn::Expr>,
        delay: Box<RetryDelay>,
    },
}

impl ToTokens for RetryDelay {
    fn to_tokens(&self, tokens: &mut proc_macro2::TokenStream) {
        let expanded = match self {
            RetryDelay::Constant(value) => {
                quote! { chronographer::task::frames::retryframe::ConstantBackoffStrategy::new(#value) }
            }

            RetryDelay::Immediate => {
                quote! { chronographer::task::frames::retryframe::ConstantBackoffStrategy::new(std::time::Duration::ZERO) }
            }

            RetryDelay::Custom(value) => quote! { #value },

            RetryDelay::Linear {
                start,
                factor,
                clamp,
            } => {
                let expanded_clamp = clamp.as_ref().map(|x| quote! {.clamp(#x)});
                let expanded_start = start.as_ref().map(|x| quote! {.start(#x)});

                quote! { chronographer::task::frames::retryframe::LinearBackoffStrategy::builder()
                    .factor(#factor)
                    #expanded_start
                    #expanded_clamp
                    .build()
                }
            }

            RetryDelay::Exponential { factor, clamp } => match clamp {
                Some(clamp) => {
                    quote! { chronographer::task::frames::retryframe::ExponentialBackoffStrategy::new_with(#factor, #clamp) }
                }
                None => {
                    quote! { chronographer::task::frames::retryframe::ExponentialBackoffStrategy::new(#factor) }
                }
            },
            RetryDelay::Jitter {
                jitter_type,
                delay,
                factor,
            } => {
                let expanded_method = match jitter_type {
                    JitterType::Full => quote! {
                        chronographer::task::frames::retryframe::JitterBackoffStrategy::full(#delay, #factor)
                    },
                    JitterType::Equal => quote! {
                        chronographer::task::frames::retryframe::JitterBackoffStrategy::equal(#delay, #factor)
                    },
                    JitterType::Decorrelated(max) => quote! {
                        chronographer::task::frames::retryframe::JitterBackoffStrategy::decorrelated(#delay, #factor, #max)
                    },
                };

                expanded_method
            }
        };

        tokens.append_all(expanded);
    }
}

impl Parse for RetryDelay {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        if input.peek(syn::Ident) {
            let ident: syn::Ident = input.parse()?;
            if ident == "immediate" {
                return Ok(RetryDelay::Immediate);
            }

            let content;
            parenthesized!(content in input);

            return match ident.to_string().as_str() {
                "constant" => Ok(Self::Constant(content.parse()?)),
                "linear" => {
                    let mut arg_parser = ArgumentParser::new(&content);
                    let factor = arg_parser.parse_required("factor")?;
                    let start = arg_parser.parse_optional("start")?;
                    let clamp = arg_parser.parse_optional("clamp")?;
                    Ok(Self::Linear {
                        start,
                        factor,
                        clamp,
                    })
                }

                "exponential" => {
                    let mut arguments = ArgumentParser::new(&content);
                    let factor = arguments.parse_required("factor")?;
                    let clamp = arguments.parse_optional("clamp")?;
                    Ok(Self::Exponential { factor, clamp })
                }

                "jitter" => {
                    let jitter_type: JitterType = content.parse()?;
                    content.parse::<Token![,]>()?;
                    let delay = Box::new(content.parse::<RetryDelay>()?);
                    content.parse::<Token![,]>()?;
                    let factor = Box::new(content.parse::<syn::Expr>()?);
                    if content.peek(Token![,]) {
                        content.parse::<Token![,]>()?;
                    }
                    Ok(Self::Jitter {
                        jitter_type,
                        factor,
                        delay,
                    })
                }

                _ => Err(input.error("Unknown delay value expression")),
            };
        }

        let fork = input.fork();
        match fork.parse() {
            Ok(v) => {
                input.advance_to(&fork);
                Ok(Self::Constant(v))
            }

            Err(_) => Ok(Self::Custom(input.parse()?)),
        }
    }
}

pub enum InnerRetryErrorFilter {
    Patterns(Vec<syn::Pat>),
    Closure(syn::ExprClosure),
    Function(syn::Ident),
    Macro(syn::ExprMacro),
}

fn try_bracketed<'a>(input: &ParseStream<'a>) -> syn::Result<ParseBuffer<'a>> {
    let content;
    bracketed!(content in input);

    Ok(content)
}

fn try_parse_patterns(content: ParseStream) -> syn::Result<InnerRetryErrorFilter> {
    let mut patterns = Vec::new();
    while !content.is_empty() {
        let pat = content.call(syn::Pat::parse_multi)?;
        let _ = content.parse::<Token![,]>();
        patterns.push(pat);
    }

    Ok(InnerRetryErrorFilter::Patterns(patterns))
}

impl InnerRetryErrorFilter {
    fn parse(input: ParseStream, blacklist: bool) -> syn::Result<Self> {
        if blacklist {
            let content;
            bracketed!(content in input);
            return try_parse_patterns(&content);
        }

        let fork = input.fork();

        if fork.peek(syn::Ident) && fork.peek2(Token![!]) {
            let mac: syn::ExprMacro = input.parse()?;
            return Ok(Self::Macro(mac));
        }

        if fork.peek(Token![|]) {
            let closure: syn::ExprClosure = input.parse()?;
            return Ok(Self::Closure(closure));
        }

        if fork.peek(syn::Ident) {
            let ident: syn::Ident = input.parse()?;
            return Ok(Self::Function(ident));
        }

        if let Ok(content) = try_bracketed(&input) {
            return try_parse_patterns(&content);
        }

        Err(input.error("Invalid retry error filter"))
    }
}

pub struct RetryErrorFilter {
    inner: InnerRetryErrorFilter,
    blacklist: bool,
}

impl Parse for RetryErrorFilter {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut blacklist = false;

        if input.peek(Token![!]) {
            let _ = input.parse::<Token![!]>()?;
            blacklist = true;
        }

        let inner = InnerRetryErrorFilter::parse(input, blacklist)?;
        Ok(RetryErrorFilter { inner, blacklist })
    }
}

pub struct RetryArguments {
    max: ValueSource<LitInt>,
    delay: Option<RetryDelay>,
    when: Option<RetryErrorFilter>,
}

impl Parse for RetryArguments {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut argument_parser = ArgumentParser::new(input);
        let max = argument_parser.parse_required("max")?;
        let delay = argument_parser.parse_optional("delay")?;
        let when = argument_parser.parse_optional("when")?;
        Ok(RetryArguments { max, delay, when })
    }
}

impl WorkflowTransform for RetryArguments {
    fn transform(&self, toks: TokenStream2) -> TokenStream2 {
        let expanded_backoff = self.delay.as_ref().map(|x| quote! { .backoff(#x) });

        let max = match &self.max {
            ValueSource::Lit(lit) => {
                let Ok(digits) = lit.base10_parse::<u32>() else {
                    return syn::Error::new_spanned(
                        lit,
                        "Retries must be a positive non-zero number",
                    )
                    .to_compile_error();
                };

                if digits == 0 {
                    return syn::Error::new_spanned(
                        lit,
                        "Retries must be a positive non-zero number",
                    )
                    .to_compile_error();
                }

                quote! { std::num::NonZeroU32::new(#lit).unwrap() }
            }

            ValueSource::Function(func) => quote! { #func },
            ValueSource::Closure(closure) => quote! { #closure },
            ValueSource::Macro(macr) => quote! { #macr },
        };

        let expanded_when = self.when.as_ref().map(|when| match &when.inner {
            InnerRetryErrorFilter::Patterns(pats) => {
                let whitelist = if when.blacklist {
                    quote! { ! }
                } else {
                    quote!()
                };
                quote! { .filter((|err| #whitelist matches!(err, #(#pats)|*)) as fn(&_) -> bool) }
            }

            InnerRetryErrorFilter::Function(func) => quote! { .filter(#func as fn(&_) -> bool) },
            InnerRetryErrorFilter::Closure(closure) => {
                quote! { .filter((#closure) as fn(&_) -> bool) }
            }
            InnerRetryErrorFilter::Macro(macr) => quote! { .filter(#macr) },
        });

        quote! {
            ::chronographer::task::frames::retryframe::RetriableTaskFrame::builder()
                .frame(#toks)
                .retries(#max)
                #expanded_when
                #expanded_backoff
                .build()
        }
    }

    fn get_type(&self, toks: TokenStream2) -> TokenStream2 {
        quote! { ::chronographer::task::frames::retryframe::RetriableTaskFrame::<#toks> }
    }
}

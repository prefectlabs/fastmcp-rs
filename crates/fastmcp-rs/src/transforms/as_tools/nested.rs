//! Requests these transforms' tools make of their own server, through its
//! middleware, answered as the client would be answered: an input request
//! comes back as it is, for the tool to pass on.
//!
//! `Context::get_prompt` and `Context::read_resource` refuse a component
//! that asks for input, because there is no client to ask; these tools
//! have one, the client that called them.

use crate::{
    Context,
    middleware::{self, Hooked, RequestError},
};

/// How deep this module's requests nest, counted in the context of each.
#[derive(Clone, Copy, Debug)]
struct Nesting(usize);

/// How many of this module's requests may nest, as many as the server's
/// own in-process calls may.
const MAX_DEPTH: usize = 32;

/// Runs `operation` through the server's middleware as a request nested in
/// the one `ctx` serves.  An unexpected error comes back as `context`'s
/// text, followed by the error's own unless the server masks error
/// details, as Python's in-process calls word it.
pub(in crate::transforms) async fn call<O: Hooked>(
    ctx: &Context,
    operation: O,
    context: impl FnOnce() -> String,
) -> Result<O::Output, RequestError> {
    let depth = ctx.get::<Nesting>().map_or(1, |nesting| nesting.0 + 1);
    if depth > MAX_DEPTH {
        return Err(RequestError::new(format!(
            "in-process calls nest too deeply (more than {MAX_DEPTH}), so a component probably calls itself"
        )));
    }
    let nested = ctx.for_nested_call(operation.incoming(), depth);
    nested.insert(Nesting(depth));
    let server = ctx.server().clone();
    match middleware::run(&server, operation, nested).await {
        Err(error) if error.cause().is_some() => {
            tracing::warn!(%error, "an in-process call failed with an unexpected error");
            match ctx.mask_error_details() {
                true => Err(RequestError::new(context())),
                false => Err(RequestError::new(format!("{}: {error}", context()))),
            }
        }
        outcome => outcome,
    }
}

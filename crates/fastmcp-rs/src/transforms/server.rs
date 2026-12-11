//! A server's transforms over everything it serves: the lists its terminal
//! functions answer with, and the one lookup that maps a name or URI a
//! client sends through the transforms to the component it reaches.
//!
//! Every path to a component asks this lookup when the server has
//! transforms: a call, read or get, an `AuthMiddleware`'s check, the
//! `Mcp-Param-*` header check, and [`ServerHandle::served_tool`].  The
//! layer below the transforms is the server as it answers without them,
//! its own components and then its providers', so a request that reaches a
//! component through the transforms is answered by the same code that
//! answers it on a server with none.

use std::{collections::HashSet, sync::Arc};

use futures::FutureExt;

use super::{
    Kind, PromptKind, ResourceKind, Served, ServedPrompt, ServedResource, ServedTemplate,
    ServedTool, TemplateKind, ToolKind,
    chain::{self, Base, Next},
};
use crate::{
    Context, ServerHandle,
    auth::{Access, AuthChecks},
    middleware::RequestError,
    prompts, protocol, resources,
    resources::serve::Listed,
    tools,
};

/// Whether `server` has transforms, so that its requests go through them.
pub(crate) fn transformed(server: &ServerHandle) -> bool {
    !server.read().transforms.is_empty()
}

/// `items` with the components `access`'s caller may not use as the
/// transforms leave them, and every component after the first of its name
/// or URI, left out.
fn admitted<K: Kind>(items: Vec<Served<K>>, access: &Access) -> Vec<K::Definition> {
    let mut seen = HashSet::new();
    let admitted = items.into_iter().filter(|item| item.allowed(access));
    let fresh = admitted.filter(|item| seen.insert(K::identity(item.definition()).to_owned()));
    fresh.map(|item| item.definition().clone()).collect()
}

/// The component the server's transforms serve as `target`, when the
/// component's own checks let `access`'s caller use it as they leave it,
/// or with no caller, whatever its checks.
async fn found<K: Kind>(
    server: &ServerHandle,
    ctx: &Context,
    target: &str,
    access: Option<&Access>,
    base: &Base<K>,
) -> Result<Option<Served<K>>, RequestError> {
    let transforms = server.transforms();
    let found = Next::new(transforms.list(), base).get(target, ctx).await?;
    Ok(found.filter(|served| access.is_none_or(|access| served.allowed(access))))
}

/// The server's tools as its transforms list them.
pub(crate) async fn list_tools(ctx: &Context) -> Result<Vec<protocol::Tool>, RequestError> {
    let server = ctx.server().clone();
    let access = Access::of(ctx);
    let below = tools::serve::listed(ctx).await;
    let own = server.read().tools.clone();
    let items = below.into_iter().map(|tool| {
        let auth = own.get(&tool.name).map(|own| own.auth.clone());
        tool_below(&server, tool, auth.unwrap_or_default())
    });
    let items = chain::listed(server.transforms().list(), items.collect(), ctx).await?;
    Ok(admitted(items, &access))
}

/// The tool a `tools/call` of `name` reaches through `server`'s
/// transforms, when `access`'s caller may use it: its own checks allow it,
/// before the transforms and after, and with `layers`, so do the server's
/// `AuthMiddleware` checks of it as the transforms leave it.  With no
/// caller, outside any request, every tool is found.
pub(crate) async fn tool(
    server: &ServerHandle,
    ctx: &Context,
    name: &str,
    access: Option<&Access>,
    layers: bool,
) -> Result<Option<ServedTool>, RequestError> {
    let below = server.clone();
    let caller = access.cloned();
    let base: Arc<Base<ToolKind>> = Arc::new(move |name: String, ctx: Context| {
        let server = below.clone();
        let caller = caller.clone();
        async move {
            let own = server.read().tools.get(&name).cloned();
            let usable = |tool: &tools::Tool| caller.as_ref().is_none_or(|a| tool.visible_to(a));
            if let Some(own) = own.filter(usable) {
                let auth = own.auth.clone();
                return Ok(Some(tool_below(&server, own.definition().clone(), auth)));
            }
            let provided = crate::providers::found_tool(&server, &name, &ctx).await;
            Ok(provided.map(|tool| tool_below(&server, tool, AuthChecks::default())))
        }
        .boxed()
    });
    let found = found(server, ctx, name, access, &*base).await?;
    let allowed = |served: &ServedTool| {
        !layers
            || access.is_none_or(|access| {
                tools::serve::layers_allow(server, access, served.definition())
            })
    };
    Ok(found.filter(allowed))
}

/// A tool the server serves without its transforms as `definition.name`,
/// answered as a server with no transforms answers it.  Each request its
/// handler gets is retargeted at that name, so a list item that a
/// transform renamed still reaches it; a template's requests keep their
/// URI, which the template matches.
fn tool_below(server: &ServerHandle, definition: protocol::Tool, auth: AuthChecks) -> ServedTool {
    let server = server.clone();
    let below = definition.name.clone();
    Served::below(
        definition,
        auth,
        &below,
        Arc::new(move |params, ctx| {
            let server = server.clone();
            let called = ctx.component().to_owned();
            async move { tools::serve::call_below(&server, params, ctx, Some(called)).await }
                .boxed()
        }),
    )
    .called_as(&below)
}

/// The server's prompts as its transforms list them.
pub(crate) async fn list_prompts(ctx: &Context) -> Result<Vec<protocol::Prompt>, RequestError> {
    let server = ctx.server().clone();
    let access = Access::of(ctx);
    let below = prompts::serve::listed(ctx).await;
    let own = server.read().prompts.clone();
    let items = below.into_iter().map(|prompt| {
        let auth = own.get(&prompt.name).map(|own| own.auth.clone());
        prompt_below(prompt, auth.unwrap_or_default())
    });
    let items = chain::listed(server.transforms().list(), items.collect(), ctx).await?;
    Ok(admitted(items, &access))
}

/// The prompt a `prompts/get` of `name` reaches through the server's
/// transforms, when `access`'s caller may see it.
pub(crate) async fn prompt(
    ctx: &Context,
    name: &str,
    access: &Access,
) -> Result<Option<ServedPrompt>, RequestError> {
    let caller = access.clone();
    let base: Arc<Base<PromptKind>> = Arc::new(move |name: String, ctx: Context| {
        let caller = caller.clone();
        async move {
            let found = prompts::serve::served_below(&ctx, &caller, &name).await;
            let own = ctx.server().read().prompts.get(&name);
            let own = own.filter(|own| own.visible_to(&caller));
            let auth = own.map(|own| own.auth).unwrap_or_default();
            Ok(found.map(|prompt| prompt_below(prompt, auth)))
        }
        .boxed()
    });
    found(ctx.server(), ctx, name, Some(access), &*base).await
}

/// A prompt the server serves without its transforms, rendered as a server
/// with no transforms renders it.
fn prompt_below(definition: protocol::Prompt, auth: AuthChecks) -> ServedPrompt {
    let below = definition.name.clone();
    Served::below(
        definition,
        auth,
        &below,
        Arc::new(|params, ctx| prompts::serve::render_below(params, ctx).boxed()),
    )
    .called_as(&below)
}

/// The server's fixed resources as its transforms list them.
pub(crate) async fn list_resources(
    ctx: &Context,
) -> Result<Vec<protocol::Resource>, RequestError> {
    let server = ctx.server().clone();
    let access = Access::of(ctx);
    let below = resources::serve::listed_resources(ctx).await;
    let items = below.into_iter().map(|resource| {
        let auth = resources::serve::own_auth(&server, &resource.uri, false);
        resource_below(resource, auth)
    });
    let items = chain::listed(server.transforms().list(), items.collect(), ctx).await?;
    Ok(admitted(items, &access))
}

/// The server's resource templates as its transforms list them.
pub(crate) async fn list_resource_templates(
    ctx: &Context,
) -> Result<Vec<protocol::ResourceTemplate>, RequestError> {
    let server = ctx.server().clone();
    let access = Access::of(ctx);
    let below = resources::serve::listed_templates(ctx).await;
    let items = below.into_iter().map(|template| {
        let auth = resources::serve::own_auth(&server, &template.uri_template, true);
        template_below(template, auth)
    });
    let items = chain::listed(server.transforms().list(), items.collect(), ctx).await?;
    Ok(admitted(items, &access))
}

/// What a `resources/read` of `uri` reaches through the server's
/// transforms, when `access`'s caller may see it: the fixed resource the
/// transforms serve at `uri`, else the template.
pub(crate) async fn resource(
    ctx: &Context,
    uri: &str,
    access: &Access,
) -> Result<Option<Reached>, RequestError> {
    let caller = access.clone();
    let fixed: Arc<Base<ResourceKind>> = Arc::new(move |uri: String, ctx: Context| {
        let caller = caller.clone();
        async move {
            let found = resources::serve::served_below(&ctx, &caller, &uri).await;
            let auth = resources::serve::own_auth(ctx.server(), &uri, false);
            Ok(found.and_then(Listed::resource).map(|r| resource_below(r, auth)))
        }
        .boxed()
    });
    if let Some(resource) = found(ctx.server(), ctx, uri, Some(access), &*fixed).await? {
        return Ok(Some(Reached::Resource(resource)));
    }
    let found = template(ctx, uri, access).await?;
    Ok(found.map(Reached::Template))
}

/// The resource template the server's transforms serve at `uri`, a URI it
/// matches or its URI template, when `access`'s caller may see it.
pub(crate) async fn template(
    ctx: &Context,
    uri: &str,
    access: &Access,
) -> Result<Option<ServedTemplate>, RequestError> {
    let caller = access.clone();
    let template: Arc<Base<TemplateKind>> = Arc::new(move |uri: String, ctx: Context| {
        let caller = caller.clone();
        async move {
            let found = resources::serve::served_below(&ctx, &caller, &uri).await;
            let found = found.and_then(Listed::template);
            Ok(found.map(|template| {
                let auth = resources::serve::own_auth(ctx.server(), &template.uri_template, true);
                template_below(template, auth)
            }))
        }
        .boxed()
    });
    found(ctx.server(), ctx, uri, Some(access), &*template).await
}

/// What a read reaches through the transforms.
pub(crate) enum Reached {
    Resource(ServedResource),
    Template(ServedTemplate),
}

impl Reached {
    /// The resource or template as the transforms list it.
    pub(crate) fn listed(&self) -> Listed {
        match self {
            Self::Resource(resource) => Listed::Resource(resource.definition().clone()),
            Self::Template(template) => Listed::Template(template.definition().clone()),
        }
    }

    /// Reads `params` from what the read reaches.
    pub(crate) async fn read(
        self,
        params: protocol::ReadResourceRequestParams,
        ctx: Context,
    ) -> Result<protocol::ReadResourceResponse, RequestError> {
        match self {
            Self::Resource(resource) => resource.call(params, ctx).await,
            Self::Template(template) => template.call(params, ctx).await,
        }
    }
}

/// A fixed resource the server serves without its transforms, read as a
/// server with no transforms reads it.
fn resource_below(definition: protocol::Resource, auth: AuthChecks) -> ServedResource {
    let below = definition.uri.clone();
    Served::below(
        definition,
        auth,
        &below,
        Arc::new(|params, ctx| resources::serve::read_below(params, ctx).boxed()),
    )
    .called_as(&below)
}

/// A resource template the server serves without its transforms, read as
/// a server with no transforms reads the URI a request gives.
fn template_below(definition: protocol::ResourceTemplate, auth: AuthChecks) -> ServedTemplate {
    let below = definition.uri_template.clone();
    Served::below(
        definition,
        auth,
        &below,
        Arc::new(|params, ctx| resources::serve::read_below(params, ctx).boxed()),
    )
}

impl ServerHandle {
    /// The tool that a `tools/call` of `name` reaches through the server's
    /// [transforms](crate::transforms), with the name it has below them
    /// ([`Served::name_before_transforms`]), or `None` when the server
    /// serves no such tool to the caller of `ctx`.  On a server with no
    /// transforms, it is the server's own tool or its first provider's.
    ///
    /// A tool the caller may not use, by its own checks or by the server's
    /// `AuthMiddleware`, is `None`, under every name a transform gives it.
    /// An extension that keys its settings by tool name finds the setting
    /// of a renamed tool through this.
    ///
    /// # Errors
    ///
    /// Returns the error of a transform that failed or panicked.
    pub async fn served_tool(
        &self,
        name: &str,
        ctx: &Context,
    ) -> Result<Option<ServedTool>, RequestError> {
        let access = crate::auth::current_caller().unwrap_or_else(|| Access::of(ctx));
        tool(self, ctx, name, Some(&access), true).await
    }
}

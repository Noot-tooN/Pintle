//! Workers glue for the shared gateway: header and configuration access, body
//! streaming and response construction. Validation lives in pintle-gateway.
use futures_util::StreamExt;
use pintle_gateway::transport;
pub(crate) use pintle_gateway::{
    RpcError, RpcResult, check_deadline, expired, invalid, unavailable,
};
use worker::*;

pub(crate) struct WorkerHeaders<'a>(pub &'a Request);
impl transport::Headers for WorkerHeaders<'_> {
    fn header(&self, name: &str) -> RpcResult<Option<String>> {
        header(self.0, name)
    }
}
pub(crate) struct WorkerConfig<'a>(pub &'a Env);
impl transport::Config for WorkerConfig<'_> {
    fn var(&self, name: &str) -> Option<String> {
        self.0.var(name).ok().map(|v| v.to_string())
    }
    fn secret(&self, name: &str) -> Option<String> {
        self.0.secret(name).ok().map(|v| v.to_string())
    }
}
pub(crate) fn header(req: &Request, name: &str) -> RpcResult<Option<String>> {
    req.headers()
        .get(name)
        .map_err(|_| invalid("invalid headers"))
}
pub(crate) async fn body(req: &mut Request) -> RpcResult<Vec<u8>> {
    transport::check_content_length(&WorkerHeaders(req))?;
    let mut stream = req
        .stream()
        .map_err(|_| invalid("unreadable request body"))?;
    let mut buffer = transport::BodyBuffer::default();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| invalid("incomplete request body"))?;
        buffer.push(&chunk)?;
    }
    Ok(buffer.into_bytes())
}
pub(crate) fn error_response(e: RpcError) -> Result<Response> {
    let response = Response::from_json(&e.body())?.with_status(e.status());
    response.headers().set("Cache-Control", "no-store")?;
    if e.allow_post() {
        response.headers().set("Allow", "POST")?;
    }
    Ok(response)
}
pub(crate) fn proto_response(bytes: Vec<u8>) -> RpcResult<Response> {
    let response = Response::from_bytes(bytes).map_err(|_| unavailable())?;
    response
        .headers()
        .set("Content-Type", "application/proto")
        .map_err(|_| unavailable())?;
    response
        .headers()
        .set("Cache-Control", "no-store")
        .map_err(|_| unavailable())?;
    Ok(response)
}

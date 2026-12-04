//! Routes Cursor metadata calls according to the supplied authentication token.
use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    body::{to_bytes, Body},
    extract::{Extension, Request},
    http::{header, HeaderValue, Response},
};
use prost::Message;

use crate::{
    api::cursor::proxy::{self, CursorProxy},
    cursor::protocol::proto::{agent::v1 as agent, aiserver::v1 as ai},
    local_app, Result,
};

#[derive(Clone, Copy, PartialEq, Message)]
struct EmptyResponse {}

pub async fn available_docs(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

pub async fn effective_user_plugins(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

pub async fn user_privacy_mode(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

pub async fn update_conversation_metadata(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(
        &proxy,
        request,
        agent::UpdateConversationMetadataResponse {},
    )
    .await
}

// BYOK 模式没有官方登录态，以下 RPC 转发上游必然 401，而客户端会高频重试
// （单日可达千次，刷屏且徒增上游请求）。它们的空应答都有明确语义：
// —— 团队设置/仓库：「OrEmptyIfNotInTeam」，空 = 不在任何团队，正是设计值；
// —— SCM 连接状态：空 = 没有外部源码管理连接，本地会话不受影响；
// —— GitHub 令牌：空令牌，客户端本就有 fallback 分支；
// —— 分析上报：空确认即视为送达。
pub async fn team_admin_settings(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

pub async fn team_repos(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

pub async fn scm_connection_status(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

pub async fn github_access_token(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

pub async fn analytics_batch(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

// 托管技能同步是 Cursor 启动后首次发送的必经路径：空应答 = 没有托管技能，
// 本地规则与技能（LocalCursorRulesService / 插件技能）照常加载。实测该请求
// 透传上游时会在 h2 透传里挂起约 226 秒，期间所有发送都停在 preparing。
pub async fn managed_skills(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

/// 3.32.25 首条消息后给 composer 命名；官方上游对 BYOK 假 token 返回 401，
/// 客户端会打 `Error renaming composer on first message`。空名称 = 保持默认
/// 标题，客户端本身就有这个 fallback。
pub async fn name_tab(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

/// 客户端用 ServerTime 校准时钟；本地返回当前毫秒时间戳即可。
pub async fn server_time(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as f64;
    route(
        &proxy,
        request,
        ai::ServerTimeResponse {
            receive_timestamp: now,
            transmit_timestamp: now,
        },
    )
    .await
}

/// 套餐信息：BYOK 没有官方订阅，空应答让客户端走「无套餐」分支。
pub async fn get_plan_info(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

/// 托管 MCP 注册表：空列表 = 没有托管服务器，本地 MCP 配置不受影响。
pub async fn get_known_servers(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

/// Source Control 的 PR 角标查询：空应答 = 当前分支没有 PR。
pub async fn scm_pull_request_for_branch(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    route(&proxy, request, EmptyResponse {}).await
}

/// In-app notice / outage banner 轮询。客户端在未登录路径下用 JSON，
/// 登录路径下用 Connect protobuf，必须按请求的 content-type 回同一种格式。
pub async fn get_notices(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let local = local_app::request_uses_local_cursor_token(request.headers());
    if !local {
        return proxy::forward(Extension(proxy), request).await;
    }
    let json = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/json"));
    consume_body(request).await?;
    if json {
        Ok(json_body(br#"{"notices":[]}"#))
    } else {
        Ok(proto(EmptyResponse {}))
    }
}

pub(crate) fn json_body(body: &'static [u8]) -> Response<Body> {
    let mut response = Response::new(Body::from(body));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&body.len().to_string()).expect("body length is valid"),
    );
    response
}

async fn route<M: Message>(
    proxy: &CursorProxy,
    request: Request<Body>,
    mock: M,
) -> Result<Response<Body>> {
    let local = local_app::request_uses_local_cursor_token(request.headers());
    if local {
        consume_body(request).await?;
        return Ok(proto(mock));
    }
    proxy::forward(Extension(proxy.clone()), request).await
}

async fn consume_body(request: Request<Body>) -> Result<()> {
    to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(|error| crate::Error::Protocol(format!("cannot read request body: {error}")))?;
    Ok(())
}

fn proto(message: impl Message) -> Response<Body> {
    let body = message.encode_to_vec();
    let length = body.len();
    let mut response = Response::new(Body::from(body));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&length.to_string()).expect("body length is valid"),
    );
    response
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    use axum::body::{to_bytes, Bytes};
    use futures_util::stream;

    use super::*;

    #[tokio::test]
    async fn local_response_consumes_request_body_before_replying() {
        let polled = Arc::new(AtomicBool::new(false));
        let observed = polled.clone();
        let body = Body::from_stream(stream::once(async move {
            observed.store(true, Ordering::SeqCst);
            Ok::<_, std::convert::Infallible>(Bytes::from_static(b"request"))
        }));

        consume_body(Request::new(body)).await.unwrap();

        assert!(polled.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn empty_unary_mock_is_bare_protobuf_without_connect_frame() {
        let response = proto(EmptyResponse {});
        assert_eq!(response.headers()[header::CONTENT_LENGTH], "0");
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn notices_json_mock_matches_the_json_client_path() {
        let response = json_body(br#"{"notices":[]}"#);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body.as_ref(), br#"{"notices":[]}"#);
    }
}

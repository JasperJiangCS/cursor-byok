//! Configures the local application proxy.
use std::{net::SocketAddr, sync::Arc};

use hudsucker::{
    certificate_authority::RcgenAuthority,
    hyper::{Request, Uri},
    rustls::crypto::aws_lc_rs,
    Body, HttpContext, HttpHandler, Proxy, RequestOrResponse,
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

use parking_lot::RwLock;

use crate::{
    api::cursor::proxy::UPSTREAM_URL_HEADER, cursor::services::tab::is_tab_path, store::TabMode,
    Error, Result,
};

use super::ca::LoadedCa;

#[derive(Default)]
pub struct ProxyRuntime {
    url: Option<String>,
    port: Option<u16>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl ProxyRuntime {
    pub fn running(&self) -> bool {
        self.task.as_ref().is_some_and(|task| !task.is_finished())
    }
    pub fn url(&self) -> Option<String> {
        self.running().then(|| self.url.clone()).flatten()
    }
    pub fn port(&self) -> Option<u16> {
        if self.running() {
            self.port
        } else {
            None
        }
    }

    pub async fn start(
        &mut self,
        backend: SocketAddr,
        ca: LoadedCa,
        requested_port: u16,
        tab_mode: Arc<RwLock<TabMode>>,
    ) -> Result<(String, u16)> {
        if let Some(url) = self.url() {
            return Ok((url, self.port.unwrap_or_default()));
        }
        let listener = bind_proxy_listener(requested_port).await?;
        let address = listener.local_addr()?;
        let (stop, done) = oneshot::channel();
        let authority = RcgenAuthority::new(ca.issuer, 1_000, aws_lc_rs::default_provider());
        let proxy = Proxy::builder()
            .with_listener(listener)
            .with_ca(authority)
            .with_rustls_connector(aws_lc_rs::default_provider())
            .with_http_handler(CursorRelay { backend, tab_mode })
            .with_graceful_shutdown(async move {
                let _ = done.await;
            })
            .build()
            .map_err(|error| Error::Store(format!("build Cursor proxy: {error}")))?;
        self.stop = Some(stop);
        self.url = Some(format!("http://{address}"));
        self.port = Some(address.port());
        self.task = Some(tokio::spawn(async move {
            if let Err(error) = proxy.start().await {
                tracing::error!(%error, "Cursor proxy stopped unexpectedly");
            }
        }));
        Ok((self.url.clone().unwrap(), address.port()))
    }

    pub async fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), task).await;
        }
        self.url = None;
        self.port = None;
    }
}

async fn bind_proxy_listener(requested_port: u16) -> Result<TcpListener> {
    let requested = SocketAddr::from(([127, 0, 0, 1], requested_port));
    match TcpListener::bind(requested).await {
        Ok(listener) => Ok(listener),
        Err(error) if requested_port != 0 => {
            tracing::warn!(%requested, %error, "configured proxy port unavailable; selecting a random port");
            Ok(TcpListener::bind("127.0.0.1:0").await?)
        }
        Err(error) => Err(error.into()),
    }
}

#[derive(Clone)]
struct CursorRelay {
    backend: SocketAddr,
    tab_mode: Arc<RwLock<TabMode>>,
}

impl HttpHandler for CursorRelay {
    async fn handle_request(
        &mut self,
        _ctx: &HttpContext,
        mut request: Request<Body>,
    ) -> RequestOrResponse {
        let original = request.uri().clone();
        let locally_routed = should_route_locally(original.path(), *self.tab_mode.read());
        if is_cursor_host(original.host().unwrap_or_default()) && locally_routed {
            if let Ok(value) = original.to_string().parse() {
                request.headers_mut().insert(UPSTREAM_URL_HEADER, value);
            }
            let path = original
                .path_and_query()
                .map(|value| value.as_str())
                .unwrap_or("/");
            if let Ok(uri) = format!("http://{}{}", self.backend, path).parse::<Uri>() {
                *request.uri_mut() = uri;
            }
        }
        request.into()
    }

    async fn should_intercept_connect(
        &mut self,
        _ctx: &HttpContext,
        request: &Request<Body>,
    ) -> bool {
        request
            .uri()
            .authority()
            .is_some_and(|authority| is_cursor_host(authority.host()))
    }

    async fn should_intercept_tls(
        &mut self,
        _ctx: &HttpContext,
        hello: hudsucker::rustls::server::ClientHello<'_>,
    ) -> bool {
        hello.server_name().is_some_and(is_cursor_host)
    }
}

pub fn is_cursor_host(host: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    matches!(host.as_str(), "api2.cursor.sh" | "api3.cursor.sh") || host.ends_with(".cursor.sh")
}

fn is_local_path(path: &str) -> bool {
    // 自动更新检查带版本号与构建哈希（/updates/api/update/<platform>/<app>/
    // <version>/<hash>/<channel>），只能前缀匹配。走本地代理时返回 204 即
    // Squirrel.Mac 的「无可用更新」语义。注意：Squirrel 的检查在 Electron 主
    // 进程里走 macOS 系统代理，不经过这里；真正锁版本的是 settings.rs 写入的
    // `update.mode: none`，本路由只覆盖碰巧把系统代理指向本代理的情况。
    if path.starts_with("/updates/api/update/") {
        return true;
    }
    // Inference / private-inference RPCs belong to the Grok build's local or
    // gateway inference paths. BYOK cannot serve them; route them locally so
    // the handler can reject them explicitly instead of silently 401-ing at
    // the Cursor upstream.
    if path.starts_with("/aiserver.v1.InferenceService/")
        || path.starts_with("/aiserver.v1.PrivateInferenceService/")
    {
        return true;
    }
    matches!(
        path,
        "/agent.v1.AgentService/RunSSE"
            | "/agent.v1.AgentService/RunPoll"
            | "/aiserver.v1.BidiService/BidiAppend"
            | "/aiserver.v1.AiService/AvailableDocs"
            | "/aiserver.v1.DashboardService/GetEffectiveUserPlugins"
            | "/aiserver.v1.DashboardService/GetUserPrivacyMode"
            | "/agent.v1.AgentService/UpdateConversationMetadata"
            | "/aiserver.v1.AiService/GetServerConfig"
            | "/aiserver.v1.ServerConfigService/GetServerConfig"
            | "/aiserver.v1.AiService/AvailableModels"
            | "/agent.v1.AgentService/GetUsableModels"
            | "/aiserver.v1.AiService/GetUsableModels"
            | "/agent.v1.AgentService/GetDefaultModelForCli"
            | "/aiserver.v1.AiService/GetDefaultModelForCli"
            | "/aiserver.v1.AiService/GetDefaultModel"
            | "/aiserver.v1.AiService/GetDefaultModelNudgeData"
            | "/aiserver.v1.AuthService/GetEmail"
            | "/aiserver.v1.AuthService/GetUserMeta"
            | "/aiserver.v1.DashboardService/GetMe"
            | "/aiserver.v1.DashboardService/GetTeams"
            | "/aiserver.v1.DashboardService/GetUserProfile"
            | "/aiserver.v1.DashboardService/GetCurrentPeriodUsage"
            | "/aiserver.v1.DashboardService/GetUsageLimitStatusAndActiveGrants"
            | "/aiserver.v1.AiService/KnowledgeBaseAdd"
            | "/aiserver.v1.AiService/KnowledgeBaseList"
            | "/aiserver.v1.AiService/KnowledgeBaseUpdate"
            | "/aiserver.v1.AiService/KnowledgeBaseRemove"
            | "/aiserver.v1.AiService/WriteGitCommitMessage"
            | "/aiserver.v1.NetworkService/IsConnected"
            | "/aiserver.v1.AnalyticsService/BootstrapStatsig"
            // 本地空应答的噪声 RPC（见 cursor/services/compatibility.rs）：
            // 若不入白名单，MITM 会把它们透传上游，本地应答形同虚设。
            | "/aiserver.v1.DashboardService/GetTeamAdminSettingsOrEmptyIfNotInTeam"
            | "/aiserver.v1.DashboardService/GetTeamReposOrEmptyIfNotInTeam"
            | "/aiserver.v1.DashboardService/GetScmConnectionStatus"
            | "/aiserver.v1.BackgroundComposerService/GetGithubAccessTokenForRepos"
            | "/aiserver.v1.AnalyticsService/Batch"
            // 托管技能同步是重启后首次发送的必经路径（AgentSkillsCursorRules
            // Service），透传时挂起 200+ 秒、期间一切发送停在 preparing。
            | "/aiserver.v1.DashboardService/GetManagedSkills"
            // 3.32.25 起客户端新增/改名的低频 RPC：本地应答避免假 token 401。
            | "/aiserver.v1.AiService/NameTab"
            | "/aiserver.v1.AiService/ServerTime"
            | "/aiserver.v1.DashboardService/GetPlanInfo"
            | "/aiserver.v1.InAppAdService/GetNotices"
            | "/aiserver.v1.MCPRegistryService/GetKnownServers"
            | "/scmapi.v0.ScmService/BatchGetPullRequestForBranch"
            // 主进程的扩展控制清单：3s 超时后回退为空清单，本地直接应答。
            | "/extensions-control"
            // 3.31+ 的 agent bidi 流式端点实际挂在 HealthService 上；
            // 旧白名单写在 BidiService 下，永远匹配不到。这里由本地快速
            // 返回 404，避免健康探测透传上游后 401 刷屏。
            | "/aiserver.v1.HealthService/StreamBidi"
            | "/aiserver.v1.HealthService/StreamBidiSSE"
            | "/aiserver.v1.HealthService/StreamBidiPoll"
            | "/auth/full_stripe_profile"
            | "/auth/stripe_profile"
    )
}

fn should_route_locally(path: &str, tab_mode: TabMode) -> bool {
    is_local_path(path) || (is_tab_path(path) && tab_mode != TabMode::Direct)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_cli_transport_and_model_metadata_routes_stay_local() {
        for path in [
            "/aiserver.v1.AiService/GetServerConfig",
            "/aiserver.v1.ServerConfigService/GetServerConfig",
            "/agent.v1.AgentService/GetDefaultModelForCli",
            "/aiserver.v1.AiService/GetDefaultModelForCli",
            "/aiserver.v1.AiService/GetDefaultModel",
            "/aiserver.v1.AiService/GetDefaultModelNudgeData",
            "/aiserver.v1.AiService/AvailableDocs",
            "/aiserver.v1.DashboardService/GetEffectiveUserPlugins",
            "/aiserver.v1.DashboardService/GetUserPrivacyMode",
            "/aiserver.v1.AuthService/GetUserMeta",
            "/agent.v1.AgentService/UpdateConversationMetadata",
            "/auth/full_stripe_profile",
            "/auth/stripe_profile",
            "/aiserver.v1.DashboardService/GetManagedSkills",
        ] {
            assert!(is_local_path(path), "{path} must not reach Cursor upstream");
        }
    }

    /// 3.32.25 新增/改名的低频 RPC 必须本地拦截，否则假 token 会拿到 401/502。
    #[test]
    fn grok_build_compatibility_paths_stay_local() {
        for path in [
            "/aiserver.v1.AiService/NameTab",
            "/aiserver.v1.AiService/ServerTime",
            "/aiserver.v1.DashboardService/GetPlanInfo",
            "/aiserver.v1.InAppAdService/GetNotices",
            "/aiserver.v1.MCPRegistryService/GetKnownServers",
            "/scmapi.v0.ScmService/BatchGetPullRequestForBranch",
            "/extensions-control",
            "/agent.v1.AgentService/RunPoll",
            "/aiserver.v1.HealthService/StreamBidi",
            "/aiserver.v1.HealthService/StreamBidiSSE",
            "/aiserver.v1.HealthService/StreamBidiPoll",
            "/aiserver.v1.InferenceService/RunInference",
            "/aiserver.v1.PrivateInferenceService/AdmitRun",
        ] {
            assert!(is_local_path(path), "{path} must not reach Cursor upstream");
        }
        // 旧白名单把流式端点的服务名写成了 BidiService，实际不存在。
        assert!(!is_local_path("/aiserver.v1.BidiService/StreamBidiSSE"));
        assert!(!is_local_path("/aiserver.v1.BidiService/StreamBidiPoll"));
    }

    /// 自动更新检查带版本号与哈希，必须按前缀整体拦截，否则一次自动升级
    /// 就会改写协议使本地劫持失效。
    #[test]
    fn update_checks_are_intercepted_by_prefix() {
        assert!(is_local_path(
            "/updates/api/update/darwin-arm64/cursor/3.31.11/f66bcf11/stable"
        ));
        assert!(is_local_path(
            "/updates/api/update/win32-x64/cursor/3.30.0/abc/beta"
        ));
        assert!(!is_local_path("/updates/api/other"));
        assert!(!is_local_path("/agent.v1.AgentService/Run"));
    }
}

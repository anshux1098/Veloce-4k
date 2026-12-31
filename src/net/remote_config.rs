use crate::net::host_pool::HostPool;
use crate::net::security::{format_reqwest_err, validate_outbound_url};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info};

#[derive(Debug, Deserialize)]
struct RemoteMirrorPayload {
    #[serde(default, alias = "4khdhub", alias = "fourkhdhub")]
    fourkhdhub_urls: Vec<String>,
}

/// Optional background poller that refreshes `4KHDHub` mirror domains every 12 hours.
pub fn spawn_remote_config_poller(
    client: reqwest::Client,
    url: Option<String>,
    fourkhdhub_pool: Arc<HostPool>,
    allow_local: bool,
) {
    let Some(raw_url) = url.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) else {
        return;
    };
    if !validate_outbound_url(&raw_url, allow_local, allow_local) {
        debug!("remote_config_url rejected by SSRF guard");
        return;
    }

    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(12 * 3600));
        loop {
            ticker.tick().await;
            match client
                .get(&raw_url)
                .timeout(Duration::from_secs(6))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(payload) = resp.json::<RemoteMirrorPayload>().await {
                        let valid: Vec<String> = payload
                            .fourkhdhub_urls
                            .into_iter()
                            .filter(|u| validate_outbound_url(u, false, false))
                            .collect();
                        if !valid.is_empty() && fourkhdhub_pool.replace_hosts(valid.clone()) {
                            info!("remote_config updated {} 4KHDHub mirrors", valid.len());
                        }
                    }
                }
                Ok(resp) => {
                    debug!("remote_config returned HTTP {}", resp.status().as_u16());
                }
                Err(e) => {
                    debug!("remote_config fetch failed: {}", format_reqwest_err(&e));
                }
            }
        }
    });
}

use crate::cache::{CacheStore, ProviderMapping};
use crate::model::{
    ContentId, HttpHeaders, MediaSource, StreamCandidate, SubtitleItem, TitleMeta,
};
use crate::net::host_pool::HostPool;
use crate::net::security::{format_reqwest_err, now_unix_secs, validate_outbound_url};
use crate::providers::cinemeta::{first_4_digit_year, title_similarity_score};
use crate::providers::ranking::{parse_human_size, parse_release};
use crate::providers::{BoxFuture, ProviderCapabilities, ProviderOutput, QueryContext, StreamProvider};
use anyhow::{anyhow, Result};
use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use dashmap::DashMap;
use futures_util::stream::{FuturesUnordered, StreamExt};
use regex::Regex;
use scraper::{Html, Selector};
use serde_json::Value;
use std::collections::HashSet;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use url::Url;

pub const DESKTOP_CHROME_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36";

#[derive(Debug, Clone)]
struct ReleaseCandidate {
    title: String,
    mirror_urls: Vec<String>,
    size_bytes: Option<u64>,
}

pub struct FourKhdHubProvider {
    client: reqwest::Client,
    pub pool: Arc<HostPool>,
    cache: Arc<CacheStore>,
    page_cache: DashMap<String, (Vec<ReleaseCandidate>, u64)>,
    allow_local: bool,
    caps: ProviderCapabilities,
}

impl FourKhdHubProvider {
    pub fn new(
        client: reqwest::Client,
        hosts: Vec<String>,
        cache: Arc<CacheStore>,
        allow_local: bool,
    ) -> Self {
        let mut pool_hosts = if hosts.is_empty() {
            vec![
                "https://4khdhub.lol".to_string(),
                "https://4khdhub.dad".to_string(),
                "https://4khdhub.fans".to_string(),
            ]
        } else {
            hosts
        };
        if let Some(promoted) = cache.get_kv("4kh:active_origin") {
            if validate_outbound_url(&promoted, allow_local, allow_local)
                && !pool_hosts.iter().any(|h| h.eq_ignore_ascii_case(&promoted))
            {
                pool_hosts.insert(0, promoted);
            }
        }
        Self {
            client,
            pool: Arc::new(HostPool::new(pool_hosts)),
            cache,
            page_cache: DashMap::new(),
            allow_local,
            caps: ProviderCapabilities {
                id: "4kh".to_string(),
                label: "4KHDHub".to_string(),
                can_yield_4k: true,
                yields_torrents: false,
                supports_subtitles: false,
                default_timeout: Duration::from_millis(5500),
                requires_tmdb: false,
            },
        }
    }

    fn primary_host(&self) -> String {
        self.pool
            .ranked_hosts()
            .into_iter()
            .next()
            .unwrap_or_else(|| "https://4khdhub.dad".to_string())
    }

    fn url_ok(&self, url: &str) -> bool {
        validate_outbound_url(url, self.allow_local, self.allow_local)
    }

    async fn resolve_match(&self, meta: &TitleMeta, content: &ContentId) -> Result<ProviderMapping> {
        if let Some(hit) = self
            .cache
            .get_provider_mapping(&meta.imdb_id, "4kh", 7 * 86400)
        {
            return Ok(hit);
        }
        let miss_key = format!("miss:4kh:{}", meta.imdb_id);
        if self.cache.is_negatively_cached(&miss_key) {
            return Err(anyhow!("4KHDHub cached miss"));
        }

        let query: String = url::form_urlencoded::byte_serialize(meta.title.as_bytes()).collect();
        let hosts = self.pool.ranked_hosts();
        let mut last_err = anyhow!("no healthy 4KHDHub mirrors");
        let mut html_opt = None;

        for base_url in hosts {
            let search_url = format!("{base_url}/?s={query}");
            if !self.url_ok(&search_url) {
                continue;
            }
            let t0 = std::time::Instant::now();
            match self
                .client
                .get(&search_url)
                .header("User-Agent", DESKTOP_CHROME_UA)
                .header("Referer", format!("{base_url}/"))
                .timeout(Duration::from_millis(3500))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    let effective_origin = format!(
                        "{}://{}",
                        resp.url().scheme(),
                        resp.url().host_str().unwrap_or("")
                    );
                    let active_origin = if effective_origin.ends_with("://")
                        || effective_origin.eq_ignore_ascii_case(&base_url)
                    {
                        base_url.clone()
                    } else {
                        // Promote live redirected origin (e.g. .dad -> .lol) so subsequent lookups & restarts skip 302 overhead.
                        let mut updated = self.pool.ranked_hosts();
                        if !updated.iter().any(|h| h.eq_ignore_ascii_case(&effective_origin)) {
                            updated.insert(0, effective_origin.clone());
                            self.pool.replace_hosts(updated);
                        }
                        self.cache.put_kv(
                            "4kh:active_origin",
                            &effective_origin,
                            now_unix_secs().saturating_add(7 * 86400),
                        );
                        effective_origin
                    };
                    match resp.text().await {
                        Ok(text) => {
                            self.pool.record_ok(&active_origin, t0.elapsed().as_millis() as u64);
                            html_opt = Some((active_origin, text));
                            break;
                        }
                        Err(e) => {
                            self.pool.record_fail(&base_url, 60);
                            last_err = anyhow!("4KHDHub read error: {}", format_reqwest_err(&e));
                        }
                    }
                }
                Ok(resp) => {
                    self.pool.record_fail(&base_url, 60);
                    last_err = anyhow!("4KHDHub HTTP {}", resp.status().as_u16());
                }
                Err(e) => {
                    self.pool.record_fail(&base_url, 60);
                    last_err = anyhow!("4KHDHub transport error: {}", format_reqwest_err(&e));
                }
            }
        }

        let Some((active_host, html_text)) = html_opt else {
            return Err(last_err);
        };

        let Some((page_url, title)) = pick_best_card(&html_text, &active_host, meta, content) else {
            self.cache.put_negative(&miss_key, "no_match", 180);
            return Err(anyhow!("4KHDHub no title match"));
        };

        let mapping = ProviderMapping {
            imdb_id: meta.imdb_id.clone(),
            provider: "4kh".to_string(),
            subject_id: page_url,
            title,
            year: meta.year,
            updated_at: now_unix_secs(),
        };
        self.cache.put_provider_mapping(&mapping);
        Ok(mapping)
    }

    async fn fetch_page_candidates(&self, page_url: &str) -> Result<Vec<ReleaseCandidate>> {
        let now = now_unix_secs();
        if let Some(entry) = self.page_cache.get(page_url) {
            if entry.value().1 > now {
                return Ok(entry.value().0.clone());
            }
        }
        let rel = Url::parse(page_url)
            .ok()
            .map(|u| match u.query() {
                Some(q) => format!("{}?{q}", u.path()),
                None => u.path().to_string(),
            })
            .unwrap_or_else(|| page_url.to_string());

        let mut last_err = anyhow!("no 4KHDHub hosts");
        for base_url in self.pool.ranked_hosts() {
            let target = if rel.starts_with("http") {
                rel.clone()
            } else {
                format!("{base_url}{rel}")
            };
            if !self.url_ok(&target) {
                continue;
            }
            let t0 = std::time::Instant::now();
            match self
                .client
                .get(&target)
                .header("User-Agent", DESKTOP_CHROME_UA)
                .header("Referer", format!("{base_url}/"))
                .timeout(Duration::from_millis(3500))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(text) = resp.text().await {
                        self.pool.record_ok(&base_url, t0.elapsed().as_millis() as u64);
                        let parsed = extract_all_release_candidates(&text);
                        if self.page_cache.len() > 64 {
                            self.page_cache.retain(|_, (_, exp)| *exp > now);
                        }
                        self.page_cache
                            .insert(page_url.to_string(), (parsed.clone(), now.saturating_add(600)));
                        return Ok(parsed);
                    }
                }
                Ok(resp) => {
                    self.pool.record_fail(&base_url, 60);
                    last_err = anyhow!("4KHDHub page HTTP {}", resp.status().as_u16());
                }
                Err(e) => {
                    self.pool.record_fail(&base_url, 60);
                    last_err = anyhow!("4KHDHub page error: {}", format_reqwest_err(&e));
                }
            }
        }
        Err(last_err)
    }

    async fn resolve_candidate(
        &self,
        cand: ReleaseCandidate,
        direct_only: bool,
    ) -> Result<Vec<StreamCandidate>> {
        let mut last_err = anyhow!("no mirrors");
        for mirror_url in cand.mirror_urls {
            match self
                .resolve_single_mirror(&cand.title, cand.size_bytes, &mirror_url, direct_only)
                .await
            {
                Ok(streams) if !streams.is_empty() => return Ok(streams),
                Ok(_) => last_err = anyhow!("mirror yielded no playable streams"),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    async fn resolve_single_mirror(
        &self,
        title: &str,
        size_bytes: Option<u64>,
        mirror_url: &str,
        direct_only: bool,
    ) -> Result<Vec<StreamCandidate>> {
        let mut current = mirror_url.to_string();
        let mut resolved_targets: Vec<(String, Option<u64>, bool)> = Vec::new();

        for _ in 0..4 {
            if let Some(norm) = normalize_mirror_url(&current) {
                current = norm;
            }
            let lower = current.to_ascii_lowercase();
            if lower.contains("greenmotors.") || lower.contains("greenmountmotors.") {
                let body = self.fetch_mirror_page(&current).await?;
                let payload = extract_greenmotors_payload(&body)
                    .ok_or_else(|| anyhow!("GreenMotors payload missing"))?;
                current = decode_greenmotors(&payload)
                    .ok_or_else(|| anyhow!("GreenMotors decode failed"))?;
            } else if lower.contains("hubdrive.") {
                let body = self.fetch_mirror_page(&current).await?;
                current = extract_hubdrive_link(&body)
                    .ok_or_else(|| anyhow!("HubDrive link missing"))?;
            } else if lower.contains("hubcloud.") && lower.contains("/drive/") {
                let body = self.fetch_mirror_page(&current).await?;
                let resolver_url = extract_hubcloud_download_link(&body)
                    .ok_or_else(|| anyhow!("HubCloud download link missing"))?;
                let resolver_body = self.fetch_mirror_page(&resolver_url).await?;
                let direct_links = extract_hubcloud_cdn_links(&resolver_body, self.allow_local);
                resolved_targets = self
                    .pick_verified_media_links(&direct_links, &resolver_url, direct_only)
                    .await;
                if resolved_targets.is_empty() {
                    return Err(anyhow!("HubCloud yielded no playable media links"));
                }
                break;
            } else {
                break;
            }
        }

        if resolved_targets.is_empty() {
            if let Some(norm) = normalize_mirror_url(&current) {
                current = norm;
            }
            if !is_intermediate_mirror_url(&current) && self.url_ok(&current) {
                resolved_targets.push((current, None, false));
            }
        }

        let mut out = Vec::with_capacity(resolved_targets.len());
        for (raw_url, verified_size, open_no_referer) in resolved_targets {
            let final_url = sanitize_media_url(&raw_url);
            if is_intermediate_mirror_url(&final_url) || !self.url_ok(&final_url) {
                continue;
            }
            let rel = parse_release(title, &final_url, verified_size.or(size_bytes));
            let headers = HttpHeaders {
                referer: if open_no_referer {
                    None
                } else {
                    Some(self.primary_host())
                },
                user_agent: Some(DESKTOP_CHROME_UA.to_string()),
                ..Default::default()
            };
            out.push(StreamCandidate {
                provider_id: "4kh".to_string(),
                provider_label: "4KHDHub".to_string(),
                source: MediaSource::Http {
                    direct_link_safe: open_no_referer && final_url.starts_with("https://"),
                    url: final_url.clone(),
                    is_hls: false,
                    headers,
                },
                resolution: rel.resolution,
                source_tier: rel.source_tier,
                hdr: rel.hdr,
                video_codec: rel.video_codec,
                audio_codec: rel.audio_codec,
                audio_channels: rel.audio_channels,
                audio_languages: rel.audio_languages,
                is_dual_audio: rel.is_dual_audio,
                container: rel.container,
                file_size_bytes: rel.size_bytes,
                filename: Some(title.to_string()),
                release_group: None,
                debrid_cached: false,
                cdn_rank: rank_cdn_host(&final_url),
                is_fallback: false,
            });
        }
        Ok(out)
    }

    async fn fetch_mirror_page(&self, url: &str) -> Result<String> {
        if !self.url_ok(url) {
            return Err(anyhow!("mirror rejected by SSRF guard"));
        }
        let resp = self
            .client
            .get(url)
            .header("User-Agent", DESKTOP_CHROME_UA)
            .header("Referer", self.primary_host())
            .timeout(Duration::from_millis(2500))
            .send()
            .await
            .map_err(|e| anyhow!("mirror fetch error: {}", format_reqwest_err(&e)))?;
        if !resp.status().is_success() {
            return Err(anyhow!("mirror HTTP {}", resp.status().as_u16()));
        }
        Ok(resp.text().await?)
    }

    async fn pick_verified_media_links(
        &self,
        candidates: &[String],
        referer: &str,
        direct_only: bool,
    ) -> Vec<(String, Option<u64>, bool)> {
        let mut ordered = candidates.to_vec();
        ordered.sort_by(|a, b| rank_cdn_host(b).cmp(&rank_cdn_host(a)));

        let mut futs: FuturesUnordered<_> = ordered
            .into_iter()
            .take(4)
            .map(|url| async move {
                if !self.url_ok(&url) {
                    return None;
                }
                let attempts: &[Option<&str>] = if direct_only {
                    &[None]
                } else {
                    &[None, Some(referer)]
                };
                for &attempt_ref in attempts {
                    let mut req = self
                        .client
                        .get(&url)
                        .header("User-Agent", DESKTOP_CHROME_UA)
                        .header("Range", "bytes=0-4095")
                        .timeout(Duration::from_millis(2500));
                    if let Some(r) = attempt_ref {
                        req = req.header("Referer", r);
                    }
                    let Ok(resp) = req.send().await else { continue };
                    if !resp.status().is_success() {
                        continue;
                    }
                    let final_url = sanitize_media_url(resp.url().as_str());
                    if !self.url_ok(&final_url) {
                        continue;
                    }
                    let ct = resp
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    if ct.contains("text/html") || ct.contains("text/plain") || ct.contains("application/json") {
                        continue;
                    }
                    let known_size = resp
                        .headers()
                        .get(reqwest::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|cr| cr.rsplit('/').next())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .filter(|&sz| sz > 0);
                    let Ok(sample) = resp.bytes().await else { continue };
                    let first = sample.iter().copied().find(|b| !b.is_ascii_whitespace());
                    if sample.is_empty() || matches!(first, Some(b'<') | Some(b'{')) {
                        continue;
                    }
                    return Some((rank_cdn_host(&final_url), final_url, known_size, attempt_ref.is_none()));
                }
                None
            })
            .collect();

        let mut valid = Vec::new();
        while let Some(item) = futs.next().await {
            if let Some(hit) = item {
                valid.push(hit);
                if valid.len() >= 2 && valid.iter().any(|v| v.0 >= 85 && v.3) {
                    break;
                }
            }
        }
        valid.sort_by(|a, b| b.0.cmp(&a.0));
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for (_, u, sz, open) in valid {
            let host = Url::parse(&u)
                .ok()
                .and_then(|p| p.host_str().map(|h| h.to_ascii_lowercase()))
                .unwrap_or_default();
            if seen.insert(host) {
                out.push((u, sz, open));
                if out.len() >= 2 {
                    break;
                }
            }
        }
        out
    }
}

impl StreamProvider for FourKhdHubProvider {
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.caps
    }

    fn fetch<'a>(&'a self, ctx: &'a QueryContext<'a>) -> BoxFuture<'a, Result<ProviderOutput>> {
        Box::pin(async move {
            let Some(meta) = ctx.title_meta else {
                return Ok(ProviderOutput::default());
            };
            let matched = self.resolve_match(meta, ctx.content).await?;
            let all = self.fetch_page_candidates(&matched.subject_id).await?;
            let mut candidates =
                filter_episode_candidates(all, ctx.content.season, ctx.content.episode);
            candidates.sort_by(|a, b| {
                desktop_4k_candidate_priority(b).cmp(&desktop_4k_candidate_priority(a))
            });

            let mut futs: FuturesUnordered<_> = candidates
                .into_iter()
                .take(6)
                .map(|c| self.resolve_candidate(c, ctx.direct_link_mode))
                .collect();

            let hard = tokio::time::sleep(Duration::from_millis(4800));
            tokio::pin!(hard);
            let mut grace: Option<Pin<Box<tokio::time::Sleep>>> = None;
            let mut streams = Vec::new();

            while !futs.is_empty() {
                tokio::select! {
                    biased;
                    res = futs.next() => {
                        let Some(item) = res else { break };
                        if let Ok(resolved) = item {
                            let has_4k = resolved.iter().any(|s| s.resolution == crate::model::Resolution::Uhd2160);
                            streams.extend(resolved);
                            if has_4k && streams.len() >= 2 && grace.is_none() {
                                grace = Some(Box::pin(tokio::time::sleep(Duration::from_millis(350))));
                            }
                        }
                    }
                    _ = async {
                        if let Some(ref mut g) = grace {
                            g.as_mut().await;
                        }
                    }, if grace.is_some() => break,
                    _ = &mut hard => break,
                }
            }

            Ok(ProviderOutput {
                streams,
                subtitles: Vec::<SubtitleItem>::new(),
            })
        })
    }
}

/// Desktop 4K-first candidate priority (fixes reference repo which penalized 4K/Remux/>6GB!).
fn desktop_4k_candidate_priority(cand: &ReleaseCandidate) -> i32 {
    let lower = cand.title.to_ascii_lowercase();
    let mut s = 0i32;
    if lower.contains("2160p") || lower.contains("4k") || lower.contains("uhd") {
        s += 500;
    } else if lower.contains("1440p") {
        s += 300;
    } else if lower.contains("1080p") {
        s += 150;
    }
    if lower.contains("remux") {
        s += 120;
    } else if lower.contains("bluray") || lower.contains("bdrip") {
        s += 80;
    } else if lower.contains("web-dl") || lower.contains("webdl") {
        s += 60;
    }
    if lower.contains("dv") || lower.contains("dolby") || lower.contains("hdr10") {
        s += 75;
    }
    if lower.contains("truehd") || lower.contains("atmos") || lower.contains("dts-hd") {
        s += 50;
    }
    if lower.contains("cam") || lower.contains("hdts") || lower.contains("telesync") {
        s -= 500;
    }
    s
}

fn pick_best_card(
    html: &str,
    active_host: &str,
    meta: &TitleMeta,
    content: &ContentId,
) -> Option<(String, String)> {
    static CARD_SEL: OnceLock<Selector> = OnceLock::new();
    static TITLE_SEL: OnceLock<Selector> = OnceLock::new();
    static META_SEL: OnceLock<Selector> = OnceLock::new();
    let doc = Html::parse_document(html);
    let card_sel = CARD_SEL.get_or_init(|| Selector::parse("a.movie-card").unwrap());
    let title_sel = TITLE_SEL.get_or_init(|| Selector::parse(".movie-card-title").unwrap());
    let meta_sel = META_SEL.get_or_init(|| Selector::parse(".movie-card-meta").unwrap());
    let want_series = content.media_type == crate::model::MediaType::Series;

    let mut best: Option<(i32, String, String)> = None;
    for card in doc.select(card_sel) {
        let Some(href) = card.value().attr("href") else { continue };
        let title = card
            .select(title_sel)
            .next()
            .map(|el| el.text().collect::<String>().trim().to_string())
            .unwrap_or_default();
        if title.is_empty() {
            continue;
        }
        let meta_text = card
            .select(meta_sel)
            .next()
            .map(|el| el.text().collect::<String>())
            .unwrap_or_default();
        let mut score = title_similarity_score(&meta.title, &title);
        if href.contains("-series-") == want_series {
            score += 25;
        } else {
            score -= 35;
        }
        if let (Some(wy), Some(ry)) = (
            meta.year,
            first_4_digit_year(&meta_text).or_else(|| first_4_digit_year(&title)),
        ) {
            if wy == ry {
                score += 20;
            }
        }
        if score >= 55 && best.as_ref().map(|(b, _, _)| score > *b).unwrap_or(true) {
            let full = if href.starts_with("http") {
                href.to_string()
            } else {
                format!("{active_host}{href}")
            };
            best = Some((score, full, title));
        }
    }
    best.map(|(_, u, t)| (u, t))
}

fn extract_all_release_candidates(html: &str) -> Vec<ReleaseCandidate> {
    static CONTAINER_SEL: OnceLock<Selector> = OnceLock::new();
    static TITLE_SEL: OnceLock<Selector> = OnceLock::new();
    static LINK_SEL: OnceLock<Selector> = OnceLock::new();
    static BADGE_SEL: OnceLock<Selector> = OnceLock::new();
    let doc = Html::parse_document(html);
    let c_sel = CONTAINER_SEL
        .get_or_init(|| Selector::parse("#episodes .episode-download-item, .download-item").unwrap());
    let t_sel = TITLE_SEL.get_or_init(|| Selector::parse(".episode-file-title, .file-title").unwrap());
    let l_sel = LINK_SEL.get_or_init(|| Selector::parse("a[href]").unwrap());
    let b_sel = BADGE_SEL.get_or_init(|| Selector::parse(".badge-size, .badge").unwrap());

    let mut out = Vec::new();
    for item in doc.select(c_sel) {
        let title = item
            .select(t_sel)
            .next()
            .map(|el| el.text().collect::<String>().trim().to_string())
            .unwrap_or_default();
        let size_bytes = item
            .select(b_sel)
            .filter_map(|b| parse_human_size(&b.text().collect::<String>()))
            .next();
        let mut mirrors: Vec<(i32, String)> = item
            .select(l_sel)
            .filter_map(|a| {
                let href = a.value().attr("href")?;
                if !href.starts_with("https://") && !href.starts_with("http://") {
                    return None;
                }
                let text = a.text().collect::<String>().to_ascii_lowercase();
                let prio = if text.contains("hubcloud") {
                    0
                } else if text.contains("hubdrive") {
                    2
                } else {
                    1
                };
                Some((prio, href.to_string()))
            })
            .collect();
        mirrors.sort_by_key(|(p, _)| *p);
        let mirror_urls: Vec<String> = mirrors.into_iter().map(|(_, u)| u).collect();
        if !mirror_urls.is_empty() {
            out.push(ReleaseCandidate {
                title: if title.is_empty() {
                    "4KHDHub Release".to_string()
                } else {
                    title
                },
                mirror_urls,
                size_bytes,
            });
        }
    }
    out
}

fn filter_episode_candidates(
    all: Vec<ReleaseCandidate>,
    season: Option<u32>,
    episode: Option<u32>,
) -> Vec<ReleaseCandidate> {
    match (season, episode) {
        (Some(s), Some(e)) => Regex::new(&format!(r"(?i)\bs0*{s}\s*e0*{e}\b"))
            .ok()
            .map(|re| all.into_iter().filter(|c| re.is_match(&c.title)).collect())
            .unwrap_or_default(),
        _ => all,
    }
}

pub fn extract_greenmotors_payload(html: &str) -> Option<String> {
    let mut idx = 0;
    while let Some(pos) = html[idx..].find("s(") {
        let abs = idx + pos + 2;
        let rest = html[abs..].trim_start();
        let Some(after_key) = rest
            .strip_prefix("'o'")
            .or_else(|| rest.strip_prefix("\"o\""))
        else {
            idx = abs;
            continue;
        };
        let Some(after_comma) = after_key.trim_start().strip_prefix(',') else {
            idx = abs;
            continue;
        };
        let trimmed = after_comma.trim_start();
        let quote = match trimmed.chars().next() {
            Some(c @ ('\'' | '"')) => c,
            _ => {
                idx = abs;
                continue;
            }
        };
        let slice = &trimmed[1..];
        if let Some(end) = slice.find(quote) {
            return Some(slice[..end].to_string());
        }
        idx = abs;
    }
    None
}

pub fn decode_greenmotors(payload: &str) -> Option<String> {
    let s1 = String::from_utf8(B64_STD.decode(payload.trim().as_bytes()).ok()?).ok()?;
    let mut s2 = String::from_utf8(B64_STD.decode(s1.trim().as_bytes()).ok()?).ok()?;
    rot13_inplace(&mut s2);
    let s3 = String::from_utf8(B64_STD.decode(s2.trim().as_bytes()).ok()?).ok()?;
    let json: Value = serde_json::from_str(&s3).ok()?;
    let o = json.get("o")?.as_str()?;
    String::from_utf8(B64_STD.decode(o.trim().as_bytes()).ok()?).ok()
}

fn rot13_inplace(s: &mut str) {
    // SAFETY: ROT13 only maps ASCII letters to ASCII letters, preserving UTF-8.
    for b in unsafe { s.as_bytes_mut() } {
        match *b {
            b'a'..=b'm' | b'A'..=b'M' => *b += 13,
            b'n'..=b'z' | b'N'..=b'Z' => *b -= 13,
            _ => {}
        }
    }
}

fn extract_hubdrive_link(html: &str) -> Option<String> {
    static SEL: OnceLock<Selector> = OnceLock::new();
    let doc = Html::parse_document(html);
    let sel = SEL.get_or_init(|| Selector::parse("a[href]").unwrap());
    doc.select(sel).find_map(|a| {
        let href = a.value().attr("href")?;
        let u = Url::parse(href).ok()?;
        (u.host_str().unwrap_or("").contains("hubcloud.") && u.path().starts_with("/drive/"))
            .then(|| href.to_string())
    })
}

fn extract_hubcloud_download_link(html: &str) -> Option<String> {
    static SEL: OnceLock<Selector> = OnceLock::new();
    let doc = Html::parse_document(html);
    let sel = SEL.get_or_init(|| {
        Selector::parse("a#download, a.btn-primary, a.btn-success, a[href*='/download/'], a[href*='gamerxyt.com'], a[href*='hubcloud.php']").unwrap()
    });
    doc.select(sel)
        .filter_map(|a| a.value().attr("href"))
        .find(|h| h.starts_with("https://"))
        .map(ToString::to_string)
}

fn extract_hubcloud_cdn_links(html: &str, allow_local: bool) -> Vec<String> {
    static SEL: OnceLock<Selector> = OnceLock::new();
    let doc = Html::parse_document(html);
    let sel = SEL.get_or_init(|| Selector::parse("a[href]").unwrap());
    let mut links = Vec::new();
    for a in doc.select(sel) {
        let Some(href) = a.value().attr("href") else { continue };
        let resolved = normalize_mirror_url(href).unwrap_or_else(|| href.to_string());
        if validate_outbound_url(&resolved, allow_local, allow_local)
            && !is_intermediate_mirror_url(&resolved)
            && is_cdn_download_url(&resolved)
            && !links.contains(&resolved)
        {
            links.push(resolved);
        }
    }
    links.sort_by(|a, b| rank_cdn_host(b).cmp(&rank_cdn_host(a)));
    links
}

fn normalize_mirror_url(raw: &str) -> Option<String> {
    let u = Url::parse(raw).ok()?;
    let host = u.host_str().unwrap_or("").to_ascii_lowercase();
    if (host == "pixeldrain.dev" || host == "pixeldrain.com") && !u.path().contains("/api/file/") {
        if let Some(seg) = u.path_segments().and_then(|mut s| s.next_back()) {
            if !seg.is_empty() && seg.len() < 64 {
                return Some(format!("https://{host}/api/file/{seg}?download"));
            }
        }
    }
    if host.ends_with(".pages.dev") {
        for (k, v) in u.query_pairs() {
            if k == "u" && !v.is_empty() {
                if let Ok(bytes) = B64_STD.decode(v.as_bytes()) {
                    if let Ok(text) = String::from_utf8(bytes) {
                        return Some(text);
                    }
                }
            }
        }
    }
    None
}

fn is_intermediate_mirror_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    lower.contains("greenmotors.")
        || lower.contains("greenmountmotors.")
        || lower.contains("hubdrive.")
        || (lower.contains("hubcloud.") && (lower.contains("/drive/") || lower.contains("/tg/")))
        || lower.contains("gamerxyt.com")
        || lower.contains("hubcloud.php")
}

fn is_cdn_download_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    lower.contains("pixel.hubcloud.")
        || lower.contains("gpdl.hubcloud.")
        || lower.contains("googleusercontent.com")
        || lower.contains("googlevideo.com")
        || lower.contains("r2.cloudflarestorage.com")
        || lower.contains("r2.dev")
        || lower.contains("workers.dev")
        || lower.contains("storage.googleapis.com")
        || lower.contains("pixeldrain.")
        || lower.contains(".mkv")
        || lower.contains(".mp4")
        || lower.contains("fsl")
        || lower.contains("cdn")
}

fn sanitize_media_url(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 16);
    for ch in raw.chars() {
        match ch {
            '[' => out.push_str("%5B"),
            ']' => out.push_str("%5D"),
            ' ' => out.push_str("%20"),
            _ => out.push(ch),
        }
    }
    out
}

fn rank_cdn_host(url: &str) -> i32 {
    let lower = url.to_ascii_lowercase();
    if lower.contains("pixel.hubcloud.") {
        100
    } else if lower.contains("googleusercontent.com") || lower.contains("googlevideo.com") {
        95
    } else if lower.contains("r2.cloudflarestorage.com") || lower.contains("r2.dev") {
        90
    } else if lower.contains("gpdl.hubcloud.") {
        86
    } else if lower.contains("pixeldrain.") {
        84
    } else if lower.contains("storage.googleapis.com") {
        80
    } else if lower.contains("workers.dev") {
        65
    } else {
        40
    }
}

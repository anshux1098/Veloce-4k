use crate::cache::CacheStore;
use crate::model::{ContentId, TitleMeta};
use crate::net::security::{format_reqwest_err, now_unix_secs};
use anyhow::{anyhow, Result};
use serde::Deserialize;
use std::collections::HashMap;
use std::time::Duration;

const CINEMETA_TTL_SECS: u64 = 30 * 24 * 3600;

#[derive(Debug, Deserialize)]
struct CinemetaResponse {
    meta: Option<CinemetaMeta>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CinemetaMeta {
    name: Option<String>,
    release_info: Option<String>,
    year: Option<serde_json::Value>,
    #[serde(alias = "moviedb_id")]
    moviedb_id: Option<serde_json::Value>,
    language: Option<String>,
    videos: Option<Vec<CinemetaVideo>>,
}

#[derive(Debug, Deserialize)]
struct CinemetaVideo {
    season: Option<u32>,
    episode: Option<u32>,
    number: Option<u32>,
    title: Option<String>,
    name: Option<String>,
}

/// Resolve title metadata via Cinemeta (30-day cache).
/// Callers treat failures gracefully as `None` so `UPSTREAM_ADDON_URLS` still query by IMDb ID.
pub async fn resolve_title_meta(
    client: &reqwest::Client,
    cache: &CacheStore,
    cinemeta_base: &str,
    content: &ContentId,
) -> Option<TitleMeta> {
    if let Some(hit) = cache.get_imdb_meta(&content.imdb_id, CINEMETA_TTL_SECS) {
        return Some(hit);
    }
    if cache.is_negatively_cached(&format!("meta:{}", content.imdb_id)) {
        return None;
    }

    let url = format!(
        "{}/meta/{}/{}.json",
        cinemeta_base.trim_end_matches('/'),
        content.media_type.as_str(),
        content.imdb_id
    );
    let res = fetch_cinemeta(client, &url, content).await;
    match res {
        Ok(meta) => {
            cache.put_imdb_meta(&meta);
            Some(meta)
        }
        Err(_) => {
            cache.put_negative(&format!("meta:{}", content.imdb_id), "cinemeta_miss", 600);
            None
        }
    }
}

async fn fetch_cinemeta(
    client: &reqwest::Client,
    url: &str,
    content: &ContentId,
) -> Result<TitleMeta> {
    let resp = client
        .get(url)
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .map_err(|e| anyhow!("cinemeta error: {}", format_reqwest_err(&e)))?;
    if !resp.status().is_success() {
        return Err(anyhow!("cinemeta HTTP {}", resp.status().as_u16()));
    }
    let body: CinemetaResponse = resp.json().await?;
    let meta = body.meta.ok_or_else(|| anyhow!("missing meta"))?;
    let title = meta
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("missing title"))?;
    let year = extract_year(meta.year.as_ref(), meta.release_info.as_deref());
    let tmdb_id = meta.moviedb_id.as_ref().and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
            .filter(|&n| n > 0)
    });
    let original_language = meta
        .language
        .map(|s| {
            s.split(',')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
        })
        .filter(|s| !s.is_empty());
    let mut episode_titles = HashMap::new();
    if let Some(videos) = meta.videos {
        for v in videos {
            if let (Some(s), Some(e)) = (v.season, v.episode.or(v.number)) {
                let t = v
                    .title
                    .or(v.name)
                    .unwrap_or_else(|| format!("Episode {e}"));
                episode_titles.insert(format!("{s}:{e}"), t);
            }
        }
    }
    Ok(TitleMeta {
        imdb_id: content.imdb_id.clone(),
        media_type: content.media_type.as_str().to_string(),
        title,
        year,
        original_language,
        tmdb_id,
        episode_titles,
        updated_at: now_unix_secs(),
    })
}

/// Optional TMDB v3 ID lookup (`TMDB_API_KEY`). Completely skipped with 0 network calls when unset.
pub async fn resolve_tmdb_id(
    client: &reqwest::Client,
    cache: &CacheStore,
    meta: &TitleMeta,
    tmdb_api_key: Option<&str>,
) -> Option<u64> {
    if let Some(id) = meta.tmdb_id.filter(|&v| v > 0) {
        return Some(id);
    }
    let key = format!("tmdb:{}", meta.imdb_id);
    if let Some(cached) = cache.get_kv(&key) {
        return cached.parse::<u64>().ok().filter(|&n| n > 0);
    }
    if cache.is_negatively_cached(&key) {
        return None;
    }
    let api_key = tmdb_api_key.map(str::trim).filter(|s| !s.is_empty())?;
    let url = format!(
        "https://api.themoviedb.org/3/find/{}?api_key={}&external_source=imdb_id",
        meta.imdb_id,
        url::form_urlencoded::byte_serialize(api_key.as_bytes()).collect::<String>()
    );
    let resp = client
        .get(&url)
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        cache.put_negative(&key, "tmdb_http", 24 * 3600);
        return None;
    }
    let val: serde_json::Value = resp.json().await.ok()?;
    let primary = if meta.media_type == "series" {
        "tv_results"
    } else {
        "movie_results"
    };
    let id = val
        .get(primary)
        .and_then(|v| v.get(0))
        .and_then(|v| v.get("id"))
        .and_then(|v| v.as_u64())
        .filter(|&n| n > 0);
    match id {
        Some(n) => {
            cache.put_kv(&key, &n.to_string(), now_unix_secs().saturating_add(30 * 86400));
            Some(n)
        }
        None => {
            cache.put_negative(&key, "tmdb_miss", 24 * 3600);
            None
        }
    }
}

pub fn first_4_digit_year(s: &str) -> Option<u16> {
    s.as_bytes().windows(4).find_map(|w| {
        if w.iter().all(|b| b.is_ascii_digit()) {
            std::str::from_utf8(w)
                .ok()
                .and_then(|t| t.parse::<u16>().ok())
                .filter(|&y| (1900..=2100).contains(&y))
        } else {
            None
        }
    })
}

fn extract_year(year_val: Option<&serde_json::Value>, release_info: Option<&str>) -> Option<u16> {
    if let Some(v) = year_val {
        if let Some(n) = v.as_u64().filter(|&n| (1900..=2100).contains(&n)) {
            return Some(n as u16);
        }
        if let Some(y) = v.as_str().and_then(first_4_digit_year) {
            return Some(y);
        }
    }
    release_info.and_then(first_4_digit_year)
}

pub fn title_similarity_score(query: &str, candidate: &str) -> i32 {
    let q_tokens: Vec<String> = tokenize_title(query);
    let c_tokens: Vec<String> = tokenize_title(candidate);
    if q_tokens.is_empty() || c_tokens.is_empty() {
        return 0;
    }
    if q_tokens == c_tokens {
        return 100;
    }
    let matches = q_tokens.iter().filter(|t| c_tokens.contains(t)).count();
    let ratio = (matches * 100) / q_tokens.len().max(c_tokens.len());
    ratio as i32
}

fn tokenize_title(s: &str) -> Vec<String> {
    s.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(|t| t.to_ascii_lowercase())
        .collect()
}

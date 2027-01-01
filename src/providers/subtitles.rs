use crate::model::{ContentId, HttpHeaders, SubtitleItem};
use crate::net::security::validate_outbound_url;
use crate::providers::upstream_addon::{read_body_capped, MAX_UPSTREAM_JSON_BYTES};
use futures_util::future::join_all;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

#[derive(Debug, Deserialize)]
struct SubResponse {
    #[serde(default)]
    subtitles: Vec<RawSub>,
}

#[derive(Debug, Deserialize)]
struct RawSub {
    #[serde(default)]
    id: String,
    #[serde(default)]
    url: String,
    #[serde(default)]
    lang: String,
}

/// Fetch, deduplicate, and sort subtitles English-first from OpenSubtitles v3 and
/// any subtitle-capable upstream addon bases.
pub async fn fetch_aggregated_subtitles(
    client: &reqwest::Client,
    content: &ContentId,
    extra: Option<&str>,
    bases: Vec<String>,
    allow_local: bool,
) -> Vec<SubtitleItem> {
    let encoded_id: String =
        url::form_urlencoded::byte_serialize(content.stremio_id().as_bytes()).collect();
    let extra_seg = extra
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.contains(".."))
        .map(|s| format!("/{s}"))
        .unwrap_or_default();

    let futs = bases.into_iter().map(|base| {
        let client = client.clone();
        let url = format!(
            "{}/subtitles/{}/{encoded_id}{extra_seg}.json",
            base.trim_end_matches('/'),
            content.media_type.as_str()
        );
        async move {
            if !validate_outbound_url(&url, allow_local, allow_local) {
                return Vec::new();
            }
            let Ok(resp) = client
                .get(&url)
                .header("Accept", "application/json")
                .timeout(Duration::from_millis(3500))
                .send()
                .await
            else {
                return Vec::new();
            };
            if !resp.status().is_success() {
                return Vec::new();
            }
            let Ok(body) = read_body_capped(resp, MAX_UPSTREAM_JSON_BYTES).await else {
                return Vec::new();
            };
            let Ok(parsed) = serde_json::from_slice::<SubResponse>(&body) else {
                return Vec::new();
            };
            let hash_match = extra_seg.contains("videoHash=");
            parsed
                .subtitles
                .into_iter()
                .filter_map(|s| {
                    let u = s.url.trim().to_string();
                    if !validate_outbound_url(&u, allow_local, allow_local) {
                        return None;
                    }
                    let lang = normalize_lang_iso(&s.lang);
                    let id_low = s.id.to_ascii_lowercase();
                    let hi = id_low.contains("hi") || s.lang.to_ascii_lowercase().contains("hi");
                    Some(SubtitleItem {
                        id: if s.id.is_empty() {
                            format!("{lang}-{}", &u[u.len().saturating_sub(8)..])
                        } else {
                            s.id
                        },
                        url: u,
                        lang,
                        is_hearing_impaired: hi,
                        hash_match,
                        headers: HttpHeaders::default(),
                    })
                })
                .collect::<Vec<_>>()
        }
    });

    let results = join_all(futs).await;
    let mut seen_urls = HashSet::new();
    let mut per_lang: HashMap<String, usize> = HashMap::new();
    let mut merged = Vec::new();

    for list in results {
        for item in list {
            if !seen_urls.insert(item.url.clone()) {
                continue;
            }
            let count = per_lang.entry(item.lang.clone()).or_insert(0);
            if *count >= 5 {
                continue;
            }
            *count += 1;
            merged.push(item);
        }
    }

    merged.sort_by(|a, b| {
        let a_en = a.lang == "eng";
        let b_en = b.lang == "eng";
        b_en.cmp(&a_en)
            .then_with(|| b.hash_match.cmp(&a.hash_match))
            .then_with(|| a.is_hearing_impaired.cmp(&b.is_hearing_impaired))
            .then_with(|| a.lang.cmp(&b.lang))
    });
    merged
}

pub fn normalize_lang_iso(raw: &str) -> String {
    let l = raw.trim().to_ascii_lowercase();
    if l == "en" || l == "eng" || l.starts_with("en-") || l.starts_with("en_") || l.contains("english") {
        "eng".to_string()
    } else if l.is_empty() {
        "und".to_string()
    } else {
        l
    }
}

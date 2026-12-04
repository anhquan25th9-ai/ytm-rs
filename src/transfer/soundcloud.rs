//! SoundCloud transfer client using SoundCloud API v2.
//!
//! Anonymously it reads public playlists from pasted links. With the `oauth_token` cookie
//! captured by the SoundCloud sign-in window, it reads the user's playlists, private
//! playlists and Liked Tracks.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, Result, bail, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde_json::Value;

use super::spotify::{Account, Entry, Playlist, SignedOut, Source, Track};

const API: &str = "https://api-v2.soundcloud.com";
const UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36";
const CLIENT_ID_CACHE: &str = "soundcloud_client_id.txt";

/// Parse a pasted SoundCloud playlist link, Likes link, or numeric playlist ID.
pub fn parse_source(link: &str) -> Result<Source> {
    let link = link.trim();
    if link.ends_with("/you/likes") {
        return Ok(Source::Liked);
    }
    if !link.is_empty() && link.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(Source::Playlist(link.to_owned()));
    }
    let url = reqwest::Url::parse(link).map_err(|_| anyhow::anyhow!(crate::tr!("transfer-error-not-soundcloud-link")))?;
    let host = url.host_str().unwrap_or_default().to_ascii_lowercase();
    ensure!(
        matches!(host.as_str(), "soundcloud.com" | "www.soundcloud.com" | "m.soundcloud.com" | "on.soundcloud.com"),
        crate::tr!("transfer-error-not-soundcloud-link")
    );
    let path = url.path().trim_matches('/');
    ensure!(
        host == "on.soundcloud.com" || path.contains("/sets/"),
        crate::tr!("transfer-error-not-soundcloud-playlist")
    );
    Ok(Source::Playlist(link.to_owned()))
}

pub struct Client {
    http: reqwest::Client,
    client_id: String,
    oauth_token: Option<String>,
}

impl Client {
    pub async fn connect(oauth_token: Option<&str>, data_dir: &Path) -> Result<Self> {
        let http = crate::proxy::apply(reqwest::Client::builder())
            .user_agent(UA)
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(20))
            .build()?;

        let client_id = load_or_fetch_client_id(&http, data_dir).await?;
        let client = Self {
            http,
            client_id,
            oauth_token: oauth_token.map(str::to_owned),
        };
        if client.oauth_token.is_some() {
            client.get_json(&format!("{API}/me"), &[]).await?;
        }
        Ok(client)
    }

    async fn get_json(&self, url: &str, extra_query: &[(&str, &str)]) -> Result<Value> {
        let mut req = self.http.get(url);
        if !url.contains("client_id=") {
            req = req.query(&[("client_id", self.client_id.as_str())]);
        }
        if !extra_query.is_empty() {
            req = req.query(extra_query);
        }
        if let Some(tok) = &self.oauth_token {
            req = req.header("Authorization", format!("OAuth {}", tok.trim().trim_matches('"')));
        }
        let resp = req.send().await?;
        if resp.status() == reqwest::StatusCode::UNAUTHORIZED {
            bail!(SignedOut);
        }
        Ok(resp.error_for_status()?.json().await?)
    }

    /// The signed-in user's name and their playlists, Liked Songs first.
    pub async fn account(&self) -> Result<Account> {
        let me = self.get_json(&format!("{API}/me"), &[]).await?;
        let user_id = me["id"].as_u64().context("SoundCloud returned no user id")?;
        let name = me["username"].as_str().unwrap_or_default().to_owned();
        let likes_count = me["likes_count"].as_u64().map(|c| c as usize);

        let mut library = vec![Entry {
            source: Source::Liked,
            name: crate::tr!("transfer-liked-songs").to_owned(),
            owner: String::new(),
            count: likes_count,
            art: None,
        }];
        let mut seen = HashSet::new();

        // User-created playlists (fall back to playlists_without_albums if needed).
        let owned_starts = [
            format!("{API}/users/{user_id}/playlists?limit=50&linked_partitioning=1"),
            format!("{API}/users/{user_id}/playlists_without_albums?limit=50&linked_partitioning=1"),
        ];
        for start in owned_starts {
            let mut next = Some(start);
            let mut ok_any = false;
            while let Some(url) = next.take() {
                match self.get_json(&url, &[]).await {
                    Ok(page) => {
                        ok_any = true;
                        for pl in page["collection"].as_array().into_iter().flatten() {
                            if let Some(entry) = parse_entry(pl) && seen.insert(entry.source.key().to_owned()) {
                                library.push(entry);
                            }
                        }
                        next = page["next_href"].as_str().map(str::to_owned);
                    }
                    Err(e) if e.is::<SignedOut>() => return Err(e),
                    Err(e) => {
                        log::warn!("soundcloud owned playlists: {e:#}");
                        break;
                    }
                }
            }
            if ok_any {
                break;
            }
        }

        // Liked playlists.
        let mut next = Some(format!("{API}/users/{user_id}/playlist_likes?limit=50&linked_partitioning=1"));
        while let Some(url) = next.take() {
            match self.get_json(&url, &[]).await {
                Ok(page) => {
                    for item in page["collection"].as_array().into_iter().flatten() {
                        if let Some(entry) = parse_entry(&item["playlist"]) && seen.insert(entry.source.key().to_owned()) {
                            library.push(entry);
                        }
                    }
                    next = page["next_href"].as_str().map(str::to_owned);
                }
                Err(e) if e.is::<SignedOut>() => return Err(e),
                Err(e) => {
                    log::warn!("soundcloud liked playlists: {e:#}");
                    break;
                }
            }
        }

        Ok(Account { name, library })
    }

    /// A playlist's name, owner, size and cover.
    pub async fn playlist_info(&self, id_or_url: &str) -> Result<Entry> {
        let pl = self.fetch_playlist_raw(id_or_url).await?;
        parse_entry(&pl).ok_or_else(|| anyhow::anyhow!(crate::tr!("transfer-error-sc-playlist-not-found")))
    }

    async fn fetch_playlist_raw(&self, id_or_url: &str) -> Result<Value> {
        let res = if id_or_url.bytes().all(|b| b.is_ascii_digit()) {
            self.get_json(&format!("{API}/playlists/{id_or_url}"), &[]).await
        } else {
            match self.get_json(&format!("{API}/resolve"), &[("url", id_or_url)]).await {
                Ok(resolved) => {
                    ensure!(resolved["kind"] == "playlist", crate::tr!("transfer-error-not-soundcloud-playlist"));
                    Ok(resolved)
                }
                Err(e) => Err(e),
            }
        };
        res.map_err(|e| {
            if e.downcast_ref::<reqwest::Error>().and_then(reqwest::Error::status) == Some(reqwest::StatusCode::NOT_FOUND) {
                anyhow::anyhow!(crate::tr!("transfer-error-sc-playlist-not-found"))
            } else {
                e
            }
        })
    }

    /// The whole playlist, hydrating track stubs that only carry an ID.
    pub async fn playlist(&self, id_or_url: &str, on_progress: impl Fn(usize, usize)) -> Result<Playlist> {
        let pl = self.fetch_playlist_raw(id_or_url).await?;
        let name = pl["title"].as_str().map(str::trim).filter(|s| !s.is_empty()).context("SoundCloud returned no playlist name")?.to_owned();
        let stubs = pl["tracks"].as_array().cloned().unwrap_or_default();
        let total = stubs.len();

        let missing: Vec<u64> = stubs
            .iter()
            .filter(|t| t["title"].is_null())
            .filter_map(|t| t["id"].as_u64())
            .collect();

        let ready_init = total.saturating_sub(missing.len());
        let done = AtomicUsize::new(ready_init);
        on_progress(ready_init, total);

        let chunks: Vec<Vec<u64>> = missing.chunks(50).map(|c| c.to_vec()).collect();
        let hydrated_batches: Vec<Vec<Value>> = stream::iter(chunks)
            .map(|chunk| async move {
                let ids = chunk.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
                let v = self.get_json(&format!("{API}/tracks"), &[("ids", ids.as_str())]).await?;
                Ok::<_, anyhow::Error>(v.as_array().cloned().unwrap_or_default())
            })
            .buffer_unordered(4)
            .inspect_ok(|list| {
                let n = list.len();
                on_progress(done.fetch_add(n, Ordering::Relaxed) + n, total);
            })
            .try_collect()
            .await?;

        let mut by_id: HashMap<u64, Value> = hydrated_batches
            .into_iter()
            .flatten()
            .filter_map(|t| Some((t["id"].as_u64()?, t)))
            .collect();

        let mut tracks = Vec::with_capacity(total);
        let mut skipped = 0;
        for stub in stubs {
            let full = if stub["title"].is_string() {
                Some(stub)
            } else {
                stub["id"].as_u64().and_then(|id| by_id.remove(&id))
            };
            match full.as_ref().and_then(parse_track) {
                Some(t) => tracks.push(t),
                None => skipped += 1,
            }
        }
        ensure!(!tracks.is_empty(), crate::tr!("transfer-error-no-songs"));
        Ok(Playlist { name, tracks, skipped })
    }

    /// The signed-in user's Liked Tracks.
    pub async fn liked(&self, on_progress: impl Fn(usize, usize)) -> Result<Playlist> {
        let me = self.get_json(&format!("{API}/me"), &[]).await?;
        let user_id = me["id"].as_u64().context("SoundCloud returned no user id")?;
        let total_est = me["likes_count"].as_u64().unwrap_or(0) as usize;

        let mut tracks = Vec::new();
        let mut skipped = 0;
        let mut next = Some(format!("{API}/users/{user_id}/track_likes?limit=200&linked_partitioning=1"));
        while let Some(url) = next.take() {
            let page = self.get_json(&url, &[]).await?;
            for item in page["collection"].as_array().into_iter().flatten() {
                match parse_track(&item["track"]) {
                    Some(t) => tracks.push(t),
                    None => skipped += 1,
                }
            }
            let total = total_est.max(tracks.len());
            on_progress(tracks.len(), total);
            next = page["next_href"].as_str().map(str::to_owned);
        }
        ensure!(!tracks.is_empty(), crate::tr!("transfer-error-no-songs"));
        Ok(Playlist {
            name: crate::tr!("transfer-liked-songs").to_owned(),
            tracks,
            skipped,
        })
    }
}

fn parse_entry(pl: &Value) -> Option<Entry> {
    let id = pl["id"].as_u64()?.to_string();
    let name = pl["title"].as_str()?.trim().to_owned();
    let owner = pl["user"]["username"].as_str().unwrap_or_default().to_owned();
    let count = pl["track_count"].as_u64().map(|c| c as usize);
    let art = pl["artwork_url"]
        .as_str()
        .or_else(|| pl["tracks"].as_array()?.first()?["artwork_url"].as_str())
        .map(|u| u.replace("-large.", "-t200x200."));
    Some(Entry {
        source: Source::Playlist(id),
        name,
        owner,
        count,
        art,
    })
}

fn parse_track(t: &Value) -> Option<Track> {
    let name = t["title"].as_str()?.trim();
    if name.is_empty() {
        return None;
    }
    let artist = t["publisher_metadata"]["artist"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| t["user"]["username"].as_str().map(str::trim).filter(|s| !s.is_empty()))?;
    let art = t["artwork_url"]
        .as_str()
        .or_else(|| t["user"]["avatar_url"].as_str())
        .map(|u| u.replace("-large.", "-t200x200."));
    let duration = t["duration"].as_u64().map(|ms| ((ms + 500) / 1000) as u32);
    Some(Track {
        name: name.to_owned(),
        artists: vec![artist.to_owned()],
        local: false,
        art,
        duration,
    })
}

async fn load_or_fetch_client_id(http: &reqwest::Client, data_dir: &Path) -> Result<String> {
    let cache = data_dir.join(CLIENT_ID_CACHE);
    if let Ok(cached) = std::fs::read_to_string(&cache) {
        let cid = cached.trim();
        if cid.len() == 32 && cid.bytes().all(|b| b.is_ascii_alphanumeric()) {
            let ok = http
                .get(format!("{API}/resolve"))
                .query(&[("url", "https://soundcloud.com"), ("client_id", cid)])
                .send()
                .await
                .is_ok_and(|r| r.status().as_u16() != 401 && r.status().as_u16() != 403);
            if ok {
                return Ok(cid.to_owned());
            }
        }
    }
    let html = http.get("https://soundcloud.com").send().await?.error_for_status()?.text().await?;
    let scripts: Vec<&str> = html
        .split("src=\"https://a-v2.sndcdn.com/assets/")
        .skip(1)
        .filter_map(|p| p.split('"').next().filter(|f| f.ends_with(".js")))
        .collect();
    for file in scripts.into_iter().rev() {
        let Ok(resp) = http.get(format!("https://a-v2.sndcdn.com/assets/{file}")).send().await else { continue };
        let Ok(js) = resp.text().await else { continue };
        if let Some(id) = js.split("client_id:\"").nth(1).and_then(|s| s.split('"').next())
            && id.len() == 32
            && id.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            let _ = std::fs::write(&cache, id);
            return Ok(id.to_owned());
        }
    }
    bail!("couldn't find SoundCloud client_id")
}

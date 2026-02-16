use anyhow::{Result, Context};
use clap::Parser;
use dashmap::{DashMap, DashSet};
use futures::stream::{self, StreamExt};
use hex;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use reqwest::{Client, redirect};
use scraper::{Html, Selector};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use url::Url;

#[derive(Parser)]
struct Args {
    /// URL to crawl
    url: String,
    /// Maximum depth to crawl
    #[arg(short, long, default_value_t = 2)]
    depth: usize,
    /// Number of concurrent requests
    #[arg(short, long, default_value_t = 20)]
    concurrency: usize,
}

struct Selectors {
    a: Selector,
    img: Selector,
    script: Selector,
    link: Selector,
}

impl Selectors {
    fn new() -> Self {
        Self {
            a: Selector::parse("a").unwrap(),
            img: Selector::parse("img").unwrap(),
            script: Selector::parse("script").unwrap(),
            link: Selector::parse("link").unwrap(),
        }
    }
}

struct SharedState {
    client: Client,
    selectors: Selectors,
    base_domain: String,
    max_depth: usize,
    /// Maps normalized URL -> depth attained during discovery
    visited: DashMap<String, usize>,
    /// Set of all resources discovered (to be downloaded)
    discovered: DashSet<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let base_url = normalize_url(Url::parse(&args.url)?);
    let base_domain = base_url.domain().context("URL must have a domain")?.to_string();

    let client = Client::builder()
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) spid-rs/0.1.0")
        .timeout(Duration::from_secs(10))
        .redirect(redirect::Policy::limited(5))
        .build()?;

    let state = Arc::new(SharedState {
        client,
        selectors: Selectors::new(),
        base_domain,
        max_depth: args.depth,
        visited: DashMap::new(),
        discovered: DashSet::new(),
    });

    let mp = MultiProgress::new();

    // --- Phase 1: Mapping ---
    let pb_map = mp.add(ProgressBar::new_spinner());
    pb_map.set_style(
        ProgressStyle::with_template("{spinner:.blue} [1/2] Mapping structure: {msg}")?
            .tick_strings(&["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]),
    );
    pb_map.enable_steady_tick(Duration::from_millis(100));

    state.discovered.insert(base_url.to_string());
    map_frontier(base_url, state.clone(), pb_map.clone(), args.concurrency).await?;
    pb_map.finish_with_message(format!("Found {} unique resources", state.discovered.len()));

    // --- Phase 2: Downloading ---
    let total = state.discovered.len() as u64;
    let pb_down = mp.add(ProgressBar::new(total));
    pb_down.set_style(
        ProgressStyle::with_template(
            "{spinner:.green} [2/2] Downloading: [{wide_bar:.cyan/blue}] {pos}/{len} ({percent}%) | ETA: {eta}"
        )?
        .progress_chars("#>-"),
    );

    download_all(state, pb_down, args.concurrency).await?;

    Ok(())
}

/// Recursively discovers all links up to max_depth using a buffered stream for concurrency.
async fn map_frontier(
    start_url: Url,
    state: Arc<SharedState>,
    pb: ProgressBar,
    concurrency: usize,
) -> Result<()> {
    let mut frontier = vec![(start_url, 0)];

    while !frontier.is_empty() {
        let current_batch = std::mem::take(&mut frontier);
        let mut stream = stream::iter(current_batch)
            .map(|(url, depth)| {
                let state = state.clone();
                let pb = pb.clone();
                async move { (depth, discover_links(url, depth, state, pb).await) }
            })
            .buffer_unordered(concurrency);

        while let Some((depth, result)) = stream.next().await {
            if let Ok(new_links) = result {
                for link in new_links {
                    if !state.visited.contains_key(link.as_str()) {
                        frontier.push((link, depth + 1));
                    }
                }
            }
        }
        pb.set_message(format!("{} unique resources identified", state.discovered.len()));
    }
    Ok(())
}

async fn discover_links(
    url: Url,
    depth: usize,
    state: Arc<SharedState>,
    _pb: ProgressBar,
) -> Result<Vec<Url>> {
    let url_str = url.to_string();
    if state.visited.contains_key(&url_str) {
        return Ok(vec![]);
    }
    state.visited.insert(url_str, depth);

    let response = state.client.get(url.clone()).send().await?;
    if !response.status().is_success() {
        return Ok(vec![]);
    }

    let ct = response.headers().get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.to_lowercase())
        .unwrap_or_default();

    if !ct.contains("text/html") {
        return Ok(vec![]);
    }

    let body = response.text().await?;
    let document = Html::parse_document(&body);
    let mut discovered_nav_links = Vec::new();

    // Link extraction logic
    let extractions = [
        (&state.selectors.a, "href", true),
        (&state.selectors.img, "src", false),
        (&state.selectors.script, "src", false),
        (&state.selectors.link, "href", false),
    ];

    for (selector, attr, is_nav) in extractions {
        for element in document.select(selector) {
            if let Some(raw_link) = element.value().attr(attr) {
                if let Ok(mut joined_url) = url.join(raw_link) {
                    joined_url = normalize_url(joined_url);
                    
                    if !is_valid_scheme(&joined_url) { continue; }

                    let is_same_domain = joined_url.domain().map(|d| d == state.base_domain).unwrap_or(false);
                    if is_same_domain {
                        state.discovered.insert(joined_url.to_string());
                        if is_nav && depth < state.max_depth {
                            discovered_nav_links.push(joined_url);
                        }
                    }
                }
            }
        }
    }

    Ok(discovered_nav_links)
}

async fn download_all(
    state: Arc<SharedState>,
    pb: ProgressBar,
    concurrency: usize,
) -> Result<()> {
    let urls: Vec<String> = state.discovered.iter().map(|kv| kv.clone()).collect();
    
    stream::iter(urls)
        .map(|url_str| {
            let state = state.clone();
            let pb = pb.clone();
            async move {
                if let Ok(url) = Url::parse(&url_str) {
                    if let Err(e) = download_resource(url, state).await {
                        pb.println(format!("Failed to download {}: {}", url_str, e));
                    }
                }
                pb.inc(1);
            }
        })
        .buffer_unordered(concurrency)
        .collect::<()>()
        .await;

    pb.finish_with_message("Download complete");
    Ok(())
}

async fn download_resource(url: Url, state: Arc<SharedState>) -> Result<()> {
    let response = state.client.get(url.clone()).send().await?;
    if !response.status().is_success() {
        return Ok(());
    }

    let content_type = response.headers().get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.to_lowercase())
        .unwrap_or_default();

    let bytes = response.bytes().await?;
    let path = get_save_path(&url, content_type.contains("text/html"));

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    // Note: User requested html5ever, however scraper (already used) 
    // is built on html5ever. For high-quality output, we serialize 
    // from the parsed tree if it's HTML.
    if content_type.contains("text/html") {
        let body_text = String::from_utf8_lossy(&bytes);
        let document = Html::parse_document(&body_text);
        let html_string = document.root_element().html();
        fs::write(path, html_string)?;
    } else {
        fs::write(path, bytes)?;
    }

    Ok(())
}

/// Normalizes a URL: removes fragments, strips default ports, and cleans path.
fn normalize_url(mut url: Url) -> Url {
    url.set_fragment(None);
    if let Some(port) = url.port() {
        if (url.scheme() == "http" && port == 80) || (url.scheme() == "https" && port == 443) {
            let _ = url.set_port(None);
        }
    }
    
    // Normalize empty path to /
    if url.path().is_empty() {
        url.set_path("/");
    }

    url
}

fn is_valid_scheme(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
}

/// Generates a local file path for a URL.
/// Handles query strings by hashing them to prevent invalid filename characters.
fn get_save_path(url: &Url, is_html: bool) -> PathBuf {
    let domain = url.domain().unwrap_or("unknown");
    let mut path_buf = PathBuf::from(domain);

    let path = url.path().trim_start_matches('/');
    if path.is_empty() {
        path_buf.push("index.html");
    } else {
        path_buf.push(path);
        // If it was a directory-style URL or no extension, add index.html
        if is_html && (url.path().ends_with('/') || Path::new(path).extension().is_none()) {
            path_buf.push("index.html");
        }
    }

    // Handle query strings by appending a hash of the query if it exists
    if let Some(query) = url.query() {
        let mut hasher = Sha256::new();
        hasher.update(query);
        let hash = hex::encode(hasher.finalize());
        let mut name = path_buf.file_name().unwrap_or_default().to_os_string();
        name.push("-q-");
        name.push(&hash[..8]);
        path_buf.set_file_name(name);
    }

    path_buf
}

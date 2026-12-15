use axum::{
    extract::State,
    http::StatusCode,
    response::{Html, Json},
    routing::{get, post},
    Router,
};
use futures::{stream, StreamExt};
use reqwest::Client;
use scraper::{Html as ScraperHtml, Selector};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::{env, sync::Arc, time::Duration};

// Praguri Jev (masurate: 0.8 = actiune clara, 0.2 = respingere clara, 0.5 = poarta inutila)
const JEV_HIGH: f64 = 0.80;
const JEV_LOW: f64 = 0.20;
const MAX_PAGES: usize = 12;

#[derive(Clone)]
enum Provider {
    // Brave Search API (cere BRAVE_API_KEY + card la inscriere)
    Brave(String),
    // Keenable public (fara cheie, limitat per IP) - folosit implicit
    Keenable,
}

#[derive(Clone)]
struct AppState {
    http: Client,
    provider: Provider,
    jev_key: String,
    high: f64,
    low: f64,
}

#[derive(Deserialize)]
struct SearchRequest {
    query: String,
    threshold: Option<f64>,
    conditions: Option<String>,
    source: Option<String>,
}

#[derive(Serialize, Clone)]
struct FilteredResult {
    title: String,
    url: String,
    relevance_score: f64,
    score_confidence: f64,
    match_confidence: f64,
    conditions_met: f64,
    verdict: &'static str,
    snippet: String,
}

#[derive(Serialize)]
struct SearchResponse {
    provider: String,
    found: usize,
    approved: usize,
    possible: usize,
    rejected: usize,
    failed: usize,
    first_error: Option<String>,
    results: Vec<FilteredResult>,
}

// Un singur tip pentru ambele providere: Brave da `description`, Keenable da `snippet`.
#[derive(Deserialize, Clone)]
struct Hit {
    #[serde(default)]
    title: String,
    url: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    snippet: Option<String>,
}

impl Hit {
    fn text(&self) -> String {
        self.snippet
            .clone()
            .or_else(|| self.description.clone())
            .unwrap_or_default()
    }
}

#[derive(Deserialize)]
struct BraveResponse {
    web: Option<BraveWeb>,
}

#[derive(Deserialize)]
struct BraveWeb {
    #[serde(default)]
    results: Vec<Hit>,
}

#[derive(Deserialize)]
struct KeenableResponse {
    #[serde(default)]
    results: Vec<Hit>,
}

#[derive(Deserialize)]
struct KeenableFetch {
    #[serde(default)]
    title: String,
    #[serde(default)]
    content: String,
}

#[tokio::main]
async fn main() {
    let jev_key = env::var("TYPESAFE_API_KEY")
        .expect("Lipseste variabila de mediu TYPESAFE_API_KEY");

    let provider = match env::var("BRAVE_API_KEY") {
        Ok(k) if !k.trim().is_empty() => {
            println!("Sursa de cautare: Brave Search API");
            Provider::Brave(k)
        }
        _ => {
            println!("Sursa de cautare: Keenable public (fara cheie). Pentru Brave: seteaza BRAVE_API_KEY.");
            Provider::Keenable
        }
    };

    let http = Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0 Safari/537.36")
        .build()
        .unwrap();

    let state = Arc::new(AppState {
        http,
        provider,
        jev_key,
        high: env::var("JEV_HIGH").ok().and_then(|v| v.parse().ok()).unwrap_or(JEV_HIGH),
        low: env::var("JEV_LOW").ok().and_then(|v| v.parse().ok()).unwrap_or(JEV_LOW),
    });

    let app = Router::new()
        .route("/", get(index_page))
        .route("/api/search", post(handle_search))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await.unwrap();
    println!("Motorul de cautare Jev ruleaza la: http://127.0.0.1:3000");
    axum::serve(listener, app).await.unwrap();
}

// Construim interogarile in functie de sursa aleasa.
// `site:` e suportat de motor, deci OLX se cauta direct in index.
fn build_queries(query: &str, source: &str) -> Vec<String> {
    match source {
        "olx" => vec![format!("site:olx.ro {query}")],
        "web" => vec![query.to_string()],
        // OLX-ul vine direct de pe olx.ro, deci pe "both" e suficient web-ul
        _ => vec![query.to_string()],
    }
}

// Paginile de lista OLX (/oferte/q-..., /judet/q-...) nu sunt anunturi concrete:
// le scoatem daca avem destule anunturi reale.
fn is_listing_page(url: &str) -> bool {
    url.contains("olx.ro") && !url.contains("/d/oferta/")
}

async fn handle_search(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<SearchRequest>,
) -> Result<Json<SearchResponse>, (StatusCode, String)> {
    let query = payload.query.trim().to_string();
    if query.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "Cautarea este goala.".into()));
    }
    let high = payload.threshold.map(|t| t.clamp(0.0, 1.0)).unwrap_or(state.high);
    let conditions = payload.conditions.unwrap_or_default().trim().to_string();

    // 1. Cautare: sursa aleasa
    let source = payload.source.unwrap_or_else(|| "both".to_string());
    let price_cap = price_limit(&conditions);
    let web_needed = source != "olx";

    let mut lists: Vec<Vec<Hit>> = Vec::new();
    let mut search_error: Option<String> = None;

    if web_needed {
        let queries = build_queries(&query, &source);
        let search_results: Vec<Result<Vec<Hit>, String>> = stream::iter(queries)
            .map(|q| {
                let st = state.clone();
                async move { web_search(&st, &q).await }
            })
            .buffer_unordered(3)
            .collect()
            .await;
        for r in search_results {
            match r {
                Ok(hits) => lists.push(hits),
                Err(e) => {
                    eprintln!("{e}");
                    search_error.get_or_insert(e);
                }
            }
        }
    }

    // Anunturile OLX vin direct de pe olx.ro (nu din indexul motorului de cautare)
    let mut olx_ok = false;
    if source == "olx" || source == "both" {
        // OLX: plafon de selectie. In modul "both" merg si 8 rezultate web in
    // aceeasi lista finala, dar OLX-ul nu are de ce sa fie redus la 12 —
    // exact anunturile bune ieseau din lista.
    let max = if web_needed { 45 } else { 60 };
        match olx_search(&state, &query, price_cap, max).await {
            Ok(hits) if !hits.is_empty() => {
                olx_ok = true;
                lists.insert(0, hits);
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("{e}");
                // rezerva: indexul motorului cu site:olx.ro
                let fallback = format!("site:olx.ro {query}");
                match web_search(&state, &fallback).await {
                    Ok(hits) if !hits.is_empty() => lists.push(hits),
                    _ => {
                        search_error.get_or_insert(e);
                    }
                }
            }
        }
    }

    if lists.is_empty() {
        let msg = search_error.unwrap_or_else(|| "Motorul de cautare nu a returnat nimic.".into());
        return Err((StatusCode::BAD_GATEWAY, msg));
    }

    // Cand avem anunturi OLX, web-ul e doar completare: nu lasam 15 pagini de
    // review-uri sa impinga anunturile in jos.
    if olx_ok {
        for list in lists.iter_mut().skip(1) {
            list.truncate(5);
        }
    }

    // Amestecam round-robin intre surse, ca web-ul sa nu ingroape OLX-ul
    let mut pool: Vec<Hit> = Vec::new();
    let mut idx = 0;
    loop {
        let mut added = false;
        for list in &lists {
            if let Some(hit) = list.get(idx) {
                pool.push(hit.clone());
                added = true;
            }
        }
        if !added {
            break;
        }
        idx += 1;
    }

    // dedupe pe URL
    let mut seen = HashSet::new();
    let mut items: Vec<Hit> = pool
        .into_iter()
        .filter(|i| i.url.starts_with("http") && seen.insert(i.url.clone()))
        .collect();

    // 2. Anunturile concrete bat listele de categorie (daca avem destule anunturi)
    let concrete = items.iter().filter(|i| !is_listing_page(&i.url)).count();
    if concrete >= 6 {
        items.retain(|i| !is_listing_page(&i.url));
    }
    // Cu OLX pe pozitia intai, anunturile stau in frunte: putem trimite mai multe
    // la filtrul Jev (web-ul singur se limiteaza la 15).
    items.truncate(if olx_ok { 45 } else { 15 });
    let found = items.len();

    // 2. Descarcare paralela + evaluare Jev
    let outcomes: Vec<Result<Option<FilteredResult>, String>> = stream::iter(items)
        .map(|item| evaluate_page(&state, &query, &conditions, item, high))
        .buffer_unordered(MAX_PAGES)
        .collect()
        .await;

    let mut results = Vec::new();
    let (mut rejected, mut failed) = (0, 0);
    let mut first_error = None;
    for outcome in outcomes {
        match outcome {
            Ok(Some(r)) => results.push(r),
            Ok(None) => rejected += 1,
            Err(e) => {
                eprintln!("{e}");
                failed += 1;
                first_error.get_or_insert(e);
            }
        }
    }

    // Ordonam dupa potrivire combinata (relevant + conditii respectate)
    results.sort_by(|a, b| {
        let ka = a.match_confidence * 0.65 + a.conditions_met * 0.35;
        let kb = b.match_confidence * 0.65 + b.conditions_met * 0.35;
        kb.total_cmp(&ka)
            .then(b.match_confidence.total_cmp(&a.match_confidence))
            .then(b.relevance_score.total_cmp(&a.relevance_score))
    });

    let approved = results.iter().filter(|r| r.verdict == "validat").count();
    let possible = results.len() - approved;

    Ok(Json(SearchResponse {
        provider: {
            let base = match state.provider {
                Provider::Brave(_) => "brave",
                Provider::Keenable => "keenable",
            };
            match (source.as_str(), olx_ok) {
                ("olx", _) => "olx".to_string(),
                (_, true) => format!("{base}+olx"),
                _ => base.to_string(),
            }
        },
        found,
        approved,
        possible,
        rejected,
        failed,
        first_error,
        results,
    }))
}

async fn web_search(state: &AppState, query: &str) -> Result<Vec<Hit>, String> {
    match &state.provider {
        Provider::Brave(key) => {
            let resp = state
                .http
                .get("https://api.search.brave.com/res/v1/web/search")
                .header("Accept", "application/json")
                .header("X-Subscription-Token", key)
                .query(&[("q", query), ("count", "15"), ("text_decorations", "false")])
                .send()
                .await
                .map_err(|e| format!("Brave: {e}"))?;

            let status = resp.status();
            if !status.is_success() {
                let body: String = resp.text().await.unwrap_or_default().chars().take(300).collect();
                return Err(format!("Brave HTTP {status}: {body}"));
            }
            let data: BraveResponse = resp
                .json()
                .await
                .map_err(|e| format!("Brave, raspuns neasteptat: {e}"))?;
            Ok(data.web.map(|w| w.results).unwrap_or_default())
        }
        Provider::Keenable => {
            let resp = state
                .http
                .post("https://api.keenable.ai/v1/search/public")
                .header("X-Keenable-Title", "jev-search")
                .json(&json!({ "query": query, "max_results": 15 }))
                .send()
                .await
                .map_err(|e| format!("Keenable: {e}"))?;

            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                let snippet: String = body.chars().take(300).collect();
                return Err(format!("Keenable HTTP {status}: {snippet}"));
            }
            let data: KeenableResponse =
                serde_json::from_str(&body).map_err(|e| format!("Keenable, raspuns neasteptat: {e}"))?;
            Ok(data.results)
        }
    }
}


// ---------- OLX direct ----------
// Pagina de cautare OLX are toate anunturile intr-un JSON (__PRERENDERED_STATE__),
// deci nu depindem de indexul unui motor de cautare ca sa vedem anunturile reale.
fn slugify(s: &str) -> String {
    let mut out = String::new();
    let mut dash = false;
    for c in s.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
            dash = false;
        } else if !dash && !out.is_empty() {
            out.push('-');
            dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

// Cel mai mare numar "de bani" din conditii (ex: "max 2500 lei", "2.500 lei").
fn price_limit(cond: &str) -> Option<f64> {
    let cs: Vec<char> = cond.chars().collect();
    let mut cleaned = String::new();
    for (i, &c) in cs.iter().enumerate() {
        let sep = c == ' ' || c == '.' || c == ',';
        let grouped = sep
            && i > 0
            && i + 3 < cs.len()
            && cs[i - 1].is_ascii_digit()
            && cs[i + 1].is_ascii_digit()
            && cs[i + 2].is_ascii_digit()
            && cs[i + 3].is_ascii_digit();
        if !grouped {
            cleaned.push(c);
        }
    }
    let mut nums: Vec<f64> = Vec::new();
    let mut cur = String::new();
    for c in cleaned.chars() {
        if c.is_ascii_digit() {
            cur.push(c);
        } else if !cur.is_empty() {
            if let Ok(n) = cur.parse::<f64>() {
                nums.push(n);
            }
            cur.clear();
        }
    }
    if !cur.is_empty() {
        if let Ok(n) = cur.parse::<f64>() {
            nums.push(n);
        }
    }
    nums.into_iter().filter(|n| *n >= 100.0).fold(None, |acc: Option<f64>, n| {
        Some(acc.map_or(n, |a| a.max(n)))
    })
}

fn unescape_js(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut it = raw.chars();
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match it.next() {
            Some('"') => out.push('"'),
            Some('\\') => out.push('\\'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('/') => out.push('/'),
            Some('u') => {
                let hex: String = (0..4).filter_map(|_| it.next()).collect();
                if let Ok(cp) = u32::from_str_radix(&hex, 16) {
                    if let Some(ch) = char::from_u32(cp) {
                        out.push(ch);
                    }
                }
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    out
}

fn extract_olx_state(html: &str) -> Option<String> {
    let marker = "__PRERENDERED_STATE__= \"";
    let start = html.find(marker)? + marker.len();
    let rest = &html[start..];
    let end = rest.find("\";").unwrap_or(rest.len());
    Some(unescape_js(&rest[..end]))
}

// Cuvintele utile din query: fara "laptop/notebook/second" si fara preturi.
// OLX cere TOATE cuvintele din query, deci "laptop thinkpad 16gb" rateaza
// anunturile care nu scriu "laptop" in titlu (ex: "Thinkpad L14 Gen6 ... 16GB").
fn core_tokens(query: &str) -> Vec<String> {
    const GENERICE: [&str; 8] = ["laptop", "notebook", "ultrabook", "pc", "second", "sh", "nou", "used"];
    query
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| t.chars().count() >= 2)
        .filter(|t| !GENERICE.contains(t))
        .filter(|t| !t.chars().all(|c| c.is_ascii_digit()))
        .map(|t| t.to_string())
        .collect()
}

// Parametrii OLX: filtru de pret pe server (search[filter_float_price:to])
// + paginare; altfel prima pagina e plina de anunturi peste buget.
fn olx_url(
    slug_query: &str,
    price_cap: Option<f64>,
    page: usize,
    order: Option<&str>,
) -> String {
    let mut url = format!("https://www.olx.ro/oferte/q-{}/?", slugify(slug_query));
    if let Some(cap) = price_cap {
        let cap = cap.max(0.0) as i64;
        url.push_str(&format!("search%5Bfilter_float_price%3Ato%5D={cap}"));
    }
    if let Some(o) = order {
        if !url.ends_with('?') {
            url.push('&');
        }
        url.push_str(&format!("search%5Border%5D={o}"));
    }
    if page > 1 {
        if !url.ends_with('?') {
            url.push('&');
        }
        url.push_str(&format!("page={page}"));
    }
    if url.ends_with('?') {
        url.pop();
    }
    url
}

async fn olx_ads(
    state: &AppState,
    slug_query: &str,
    price_cap: Option<f64>,
    page: usize,
    order: Option<&str>,
) -> Result<Vec<serde_json::Value>, String> {
    let url = olx_url(slug_query, price_cap, page, order);
    let resp = state
        .http
        .get(&url)
        .header("Accept-Language", "ro-RO,ro;q=0.9")
        .send()
        .await
        .map_err(|e| format!("OLX {url}: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("OLX {url}: HTTP {}", resp.status()));
    }
    let body = resp.text().await.map_err(|e| format!("OLX {url}: {e}"))?;
    let state_json = extract_olx_state(&body).ok_or_else(|| format!("OLX {url}: fara __PRERENDERED_STATE__"))?;
    let v: serde_json::Value =
        serde_json::from_str(&state_json).map_err(|e| format!("OLX {url}: JSON {e}"))?;
    Ok(v.pointer("/listing/listing/ads")
        .and_then(|a| a.as_array())
        .cloned()
        .unwrap_or_default())
}

// Cat de "modern" e anuntul. OLX sorteaza dupa relevanta, nu dupa generatie,
// asa ca anunturile noi (E14 Gen6, L14 Gen5, Ultra 5/7) ies in fata celor
// vechi doar daca le punctam noi.
fn ad_modernity(text: &str) -> i64 {
    const PUTERNICE: [&str; 12] = [
        "gen 5", "gen5", "gen 6", "gen6", "gen 7", "gen7", "ultra 5", "ultra5", "ultra 7",
        "ultra7", "ultra 9", "ai ",
    ];
    const MEDII: [&str; 12] = [
        "16gb", "16 gb", "32gb", "32 gb", "ryzen 7", "ryzen7", "i7-1", "i7 1", "2025", "2024",
        "garantie", "nou",
    ];
    let t = text.to_lowercase();
    let mut s = 0;
    for k in PUTERNICE {
        if t.contains(k) {
            s += 3;
        }
    }
    for k in MEDII {
        if t.contains(k) {
            s += 1;
        }
    }
    // RAM mare / DDR5 = configuratie mai buna la acelasi pret
    if t.contains("ddr5") {
        s += 1;
    }
    for k in ["24gb", "24 gb", "32gb", "32 gb", "40gb", "40 gb", "48gb", "48 gb", "64gb", "64 gb"] {
        if t.contains(k) {
            s += 2;
            break;
        }
    }
    s
}

// RAM cerut in query ("16gb", "16 gb", "32gb ram") -> numarul de GB.
fn ram_needed(query: &str) -> Option<i64> {
    let q = query.to_lowercase();
    let b: Vec<char> = q.chars().collect();
    let mut i = 0;
    let mut best: Option<i64> = None;
    while i < b.len() {
        if b[i].is_ascii_digit() {
            let st = i;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            let num: i64 = b[st..i].iter().collect::<String>().parse().unwrap_or(0);
            let mut j = i;
            while j < b.len() && b[j] == ' ' {
                j += 1;
            }
            let gb = j + 1 < b.len() && b[j] == 'g' && b[j + 1] == 'b';
            // plafon 256: peste asta e stocare (512gb, 1tb), nu RAM
            if gb && num >= 4 && num <= 256 && best.map_or(true, |c| num > c) {
                best = Some(num);
            }
        } else {
            i += 1;
        }
    }
    best
}

// Tokenii query-ului fara indicatia de RAM (ca sa putem cere alte capacitati).
fn tokens_no_ram(query: &str) -> Vec<String> {
    core_tokens(query)
        .into_iter()
        .filter(|t| {
            let d: String = t.chars().take_while(|c| c.is_ascii_digit()).collect();
            let rest = &t[d.len()..];
            let is_ram = !d.is_empty() && (rest == "gb" || rest == "g" || rest == "gram");
            !is_ram && t != "gb" && t != "ram" && t != "memorie"
        })
        .collect()
}

// RAM declarat in titlu/descriere ("40gb ram", "16 GB", "16Gb/32Gb").
fn ram_in(text: &str) -> Option<i64> {
    let t = text.to_lowercase();
    let b: Vec<char> = t.chars().collect();
    let mut i = 0;
    let mut best: Option<i64> = None;
    while i < b.len() {
        if b[i].is_ascii_digit() {
            let st = i;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            let num: i64 = b[st..i].iter().collect::<String>().parse().unwrap_or(0);
            let mut j = i;
            while j < b.len() && b[j] == ' ' {
                j += 1;
            }
            if j + 1 < b.len() && b[j] == 'g' && b[j + 1] == 'b' && (16..=128).contains(&num) {
                if best.map_or(true, |c| num > c) {
                    best = Some(num);
                }
            }
        } else {
            i += 1;
        }
    }
    best
}

// Zile scurte de la o data ISO ("2026-12-12T...") pana acum, ca sa punctam
// anunturile proaspete fara sa depindem de vreo librarie de date.
fn age_days(stamp: &str) -> Option<i64> {
    let d = stamp.get(0..10)?;
    let mut it = d.split('-');
    let y: i64 = it.next()?.parse().ok()?;
    let m: i64 = it.next()?.parse().ok()?;
    let dd: i64 = it.next()?.parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&dd) {
        return None;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs() as i64;
    // days_from_civil (Howard Hinnant): data civila -> zile de la 1970-01-01
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = if y2 >= 0 { y2 } else { y2 - 399 } / 400;
    let yoe = y2 - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + dd - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    Some((now / 86400 - days).max(0))
}

async fn olx_search(
    state: &AppState,
    query: &str,
    price_cap: Option<f64>,
    max: usize,
) -> Result<Vec<Hit>, String> {
    // Aducem in paralel: query-ul complet (pagina 1) + query-ul "curat" pe mai multe
    // pagini. OLX sorteaza dupa relevanta, asa ca paginile 2-4 scot la iveala si
    // anunturile mai scumpe/noi (E14 Gen6, L14 Gen6) pe care prima pagina le ascunde.
    let core = core_tokens(query).join(" ");
    let core = if core.trim().is_empty() { query.trim().to_string() } else { core };
    let pages = if max > 8 { 6 } else { 2 };

    let mut reqs: Vec<(String, usize, Option<&'static str>)> = vec![(query.trim().to_string(), 1, None)];
    for p in 1..=pages {
        reqs.push((core.clone(), p, None));
    }
    // Al doilea unghi de atac: OLX are si sortare pe cele mai noi. Anunturile proaspete
    // (care nu apuca inca in topul de relevanta) sunt exact ce aduce un om in prima
    // pagina de rezultate. Fara cron, fara stare: doar o cerere in plus, la fiecare cautare.
    if !reqs.iter().any(|(q, p, o)| q == &core && *p == 1 && *o == Some("created_at:desc")) {
        reqs.push((core.clone(), 1, Some("created_at:desc")));
    }
    // Sub un plafon de pret, sortarea crescatoare scoate chilipirurile de la baza
    // intervalului (pe care relevanta le ingroapa sub anunturi scumpe/promovate).
    if price_cap.is_some() && !core.trim().is_empty() {
        reqs.push((core.clone(), 1, Some("filter_float_price:asc")));
    }

    // OLX cere TOATE cuvintele: un anunt cu "40gb ram" nu iese la "thinkpad 16gb".
    // Deci cerem si celelalte capacitati >= minimul din query.
    let base = tokens_no_ram(query).join(" ");
    if !base.trim().is_empty() {
        for p in 1..=3 {
            reqs.push((base.clone(), p, None));
        }
        if let Some(min) = ram_needed(query) {
            for cap in [24, 32, 40, 48, 64] {
                if cap >= min && cap <= 256 {
                    let q = format!("{base} {cap}gb");
                    for p in 1..=2 {
                        reqs.push((q.clone(), p, None));
                    }
                }
            }
        }
    }
    reqs.dedup();

    let n = reqs.len();
    let results: Vec<(usize, Result<Vec<serde_json::Value>, String>)> = stream::iter(0..n)
        .map(|i| {
            let st = state.clone();
            let (slug, page, order) = (reqs[i].0.clone(), reqs[i].1, reqs[i].2);
            async move { (i, olx_ads(&st, &slug, price_cap, page, order).await) }
        })
        .buffer_unordered(6)
        .collect()
        .await;
    let mut ordered: Vec<Vec<serde_json::Value>> = vec![Vec::new(); n];
    let mut err: Option<String> = None;
    for (i, r) in results {
        match r {
            Ok(ads) => ordered[i] = ads,
            Err(e) => {
                if err.is_none() {
                    err = Some(e);
                }
            }
        }
    }

    let tokens = core_tokens(query);
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut hits: Vec<Hit> = Vec::new();
    let mut ages: Vec<i64> = Vec::new();
    let longest = ordered.iter().map(|l| l.len()).max().unwrap_or(0);
    for round in 0..longest {
        for list in &ordered {
            let Some(ad) = list.get(round) else { continue };
            let id = ad.get("id").and_then(|x| x.as_i64()).map(|i| i.to_string()).unwrap_or_default();
            if !id.is_empty() && seen.contains(&id) {
                continue;
            }
            let title = ad.get("title").and_then(|x| x.as_str()).unwrap_or("").trim().to_string();
            let url = ad.get("url").and_then(|x| x.as_str()).unwrap_or("").to_string();
            if title.is_empty() || !url.contains("/d/oferta/") {
                continue;
            }
            let price = ad
                .pointer("/price/regularPrice/value")
                .and_then(|x| x.as_f64())
                .filter(|v| *v > 0.0);
            if let (Some(cap), Some(pr)) = (price_cap, price) {
                if pr > cap {
                    continue;
                }
            }
            let display = ad
                .get("price")
                .and_then(|x| x.get("displayValue"))
                .and_then(|x| x.as_str())
                .unwrap_or("");
            let city = ad
                .pointer("/location/cityName")
                .and_then(|x| x.as_str())
                .unwrap_or("");
            let desc_html = ad.get("description").and_then(|x| x.as_str()).unwrap_or("");
            let desc: String = extract_clean_text(desc_html).chars().take(1200).collect();

            // Campuri structurate de la OLX (nu ghicite din text): capacitatea RAM
            // si data ultimei actualizari a anuntului.
            let ram_param = ad
                .get("params")
                .and_then(|x| x.as_array())
                .and_then(|arr| {
                    arr.iter()
                        .find(|p| {
                            p.get("key").and_then(|k| k.as_str())
                                == Some("capacitate_memorie_ram")
                        })
                        .and_then(|p| p.get("value"))
                        .and_then(|v| v.as_str())
                })
                .map(|s| s.trim().to_string())
                .unwrap_or_default();
            let stamp = ad
                .get("lastRefreshTime")
                .or_else(|| ad.get("createdTime"))
                .and_then(|x| x.as_str())
                .unwrap_or("");
            let fresh_age = age_days(stamp);

            // filtrare grosiera: anuntul trebuie sa contina macar un cuvant util din query
            let hay = format!("{} {} {}", title.to_lowercase(), desc.to_lowercase(), city.to_lowercase());
            if !tokens.is_empty() && !tokens.iter().any(|t| hay.contains(t.as_str())) {
                continue;
            }
            if !id.is_empty() {
                seen.insert(id);
            }
            let mut snippet = format!("Pret: {display} | {city} | {desc}");
            if !ram_param.is_empty() {
                snippet.push_str(&format!(" | RAM: {ram_param}"));
            }
            if let Some(a) = fresh_age {
                snippet.push_str(&format!(" | actualizat acum {a} zile"));
            }
            hits.push(Hit {
                title,
                url,
                description: Some(snippet.clone()),
                snippet: Some(snippet),
            });
            ages.push(fresh_age.unwrap_or(999));
        }
    }

    // Prea multe anunturi pentru filtrul Jev. Selectie pe 2 criterii, in ordinea asta:
    // 1) anunturi care declara RAM >= minimul cerut (40GB nu iese la "16gb", dar e valid);
    // 2) modernitate (Gen5/6/7, Ultra, DDR5, garantie);
    // 3) restul in ordinea de relevanta OLX (ca sa nu pierdem T14/L14 ieftine).
    if hits.len() > max {
        let need = ram_needed(query).unwrap_or(0);
        let n = hits.len();
        let mut score = vec![0i64; n];
        let mut prices = vec![0i64; n];
        let mut ram_ok = vec![false; n];
        for (i, h) in hits.iter().enumerate() {
            let hay = format!("{} {}", h.title, h.snippet.as_deref().unwrap_or("")).to_lowercase();
            score[i] = ad_modernity(&hay);
            // Anunt proaspat = semnal de piata, nu chilipir uitat. Apare dupa ce
            // l-am cerut explicit cu sortarea created_at:desc.
            match ages.get(i).copied().unwrap_or(999) {
                0..=7 => score[i] += 2,
                8..=30 => score[i] += 1,
                _ => {}
            }
            // In acelasi buget, anuntul mai scump e de regula configuratia mai noua
            // (E14 Gen6 2300 vs T470 1100), deci pretul intra usor in scor.
            if let Some(pi) = hay.find("pret: ") {
                let digits: String = hay[pi + 6..]
                    .chars()
                    .take_while(|c| c.is_ascii_digit() || *c == ' ' || *c == '.' || *c == ',')
                    .filter(|c| c.is_ascii_digit())
                    .collect();
                if let Ok(pr) = digits.parse::<i64>() {
                    prices[i] = pr;
                    score[i] += (pr / 600).min(4);
                }
            }
            if need >= 4 {
                match ram_in(&hay) {
                    // declara destula RAM: candidat clar
                    Some(gb) if gb >= need => {
                        ram_ok[i] = true;
                        score[i] += 8;
                    }
                    // nu declara RAM deloc (titlu scurt, fara descriere): nu-l
                    // pedepsim, dar nu-l urcam peste cei care declara
                    None => score[i] += 4,
                    // declara mai putin decat cere userul
                    _ => {}
                }
            }
        }
        let mut by_score: Vec<usize> = (0..n).collect();
        // La scor egal castiga anuntul mai scump: in acelasi buget e configuratia mai buna.
        by_score.sort_by(|&a, &b| (score[b], prices[b]).cmp(&(score[a], prices[a])));
        if std::env::var("OLX_DEBUG").is_ok() {
            for (rank, &i) in by_score.iter().enumerate().take(60) {
                eprintln!(
                    "DBG {:>3} score={:>3} pret={:>5} ram={} {:.60}",
                    rank + 1,
                    score[i],
                    prices[i],
                    if ram_ok[i] { "Y" } else { "n" },
                    hits[i].title
                );
            }
        }
        let mut take = vec![false; n];
        let mut count = 0usize;
        let a_quota = max * 3 / 5;
        for &i in by_score.iter() {
            if count >= a_quota {
                break;
            }
            if ram_ok[i] {
                take[i] = true;
                count += 1;
            }
        }
        for &i in by_score.iter() {
            if count >= max {
                break;
            }
            if !take[i] {
                take[i] = true;
                count += 1;
            }
        }
        // ordinea finala: RAM bun + moderni (scor desc), apoi restul in ordinea OLX
        let mut order: Vec<usize> = Vec::with_capacity(n);
        for &i in by_score.iter() {
            if take[i] {
                order.push(i);
            }
        }
        let mut slot: Vec<Option<Hit>> = hits.into_iter().map(Some).collect();
        hits = order.into_iter().filter_map(|i| slot[i].take()).collect();
    }
    if hits.is_empty() {
        return Err(err.unwrap_or_else(|| "OLX: niciun anunt sub pretul maxim cerut.".into()));
    }
    Ok(hits)
}

async fn evaluate_page(
    state: &AppState,
    user_query: &str,
    conditions: &str,
    item: Hit,
    high: f64,
) -> Result<Option<FilteredResult>, String> {
    let search_text = item.text();
    // Anunturile OLX vin cu titlu, pret si descriere din pagina de cautare:
    // nu mai descarcam pagina anuntului (4 MB fiecare, fara informatie in plus).
    let mut page_text = if item.url.contains("/d/oferta/") && search_text.trim().len() >= 200 {
        search_text.clone()
    } else {
        fetch_page_text(state, &item.url).await
    };

    // Pagini blocate / generate din JS: folosim textul din motorul de cautare
    if page_text.trim().len() < 200 {
        if search_text.trim().len() > page_text.trim().len() {
            page_text = search_text.clone();
        }
    }

    if page_text.trim().is_empty() {
        return Ok(None);
    }

    let truncated: String = page_text.chars().take(6000).collect();
    let context_state = format!(
        "Titlu: {}\nURL: {}\nContinut pagina:\n{}",
        item.title, item.url, truncated
    );

    let cond_text = if conditions.is_empty() {
        "Pagina prezinta informatii concrete si verificabile: model exact, configurare si pret.".to_string()
    } else {
        format!("Conditiile cerute sunt: {conditions}. Pagina respecta aceste conditii?")
    };

    let jev_body = json!({
        "model": "jev-latest",
        "state": context_state,
        "questions": {
            "is_relevant": {
                "type": "noul",
                "instructions": format!(
                    "Cautarea utilizatorului este: '{}'. Contine aceasta pagina o oferta reala, un anunt activ sau informatii directe care raspund exact la aceasta cautare (nu doar o pagina generica de categorie sau un articol irelevant)?",
                    user_query
                )
            },
            "meets_conditions": {
                "type": "noul",
                "instructions": cond_text
            },
            "quality_score": {
                "type": "score",
                "instructions": format!(
                    "Cat de bine si complet raspunde aceasta pagina la cautarea: '{}'?",
                    user_query
                ),
                "criteria": [
                    "Irelevanta sau expirata",
                    "Partial relevanta",
                    "Exact ce cauta utilizatorul, cu detalii clare"
                ]
            }
        }
    });

    let jev_resp = state
        .http
        .post("https://api.typesafe.ai/v1/systemone")
        .bearer_auth(&state.jev_key)
        .json(&jev_body)
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .map_err(|e| format!("Jev: {e}"))?;

    let status = jev_resp.status();
    if !status.is_success() {
        let body: String = jev_resp.text().await.unwrap_or_default().chars().take(300).collect();
        return Err(format!("Jev HTTP {status}: {body}"));
    }

    let json_val: Value = jev_resp
        .json()
        .await
        .map_err(|e| format!("Jev, raspuns neasteptat: {e}"))?;
    let noul_prob = json_val["answers"]["is_relevant"]["noul"]
        .as_f64()
        .ok_or("Jev: lipseste answers.is_relevant.noul")?;
    let score = json_val["answers"]["quality_score"]["score"]
        .as_f64()
        .unwrap_or(0.0);
    let score_conf = json_val["answers"]["quality_score"]["confidence"]
        .as_f64()
        .unwrap_or(0.0);
    let meets = json_val["answers"]["meets_conditions"]["noul"]
        .as_f64()
        .unwrap_or(0.0);

    let has_cond = !conditions.trim().is_empty();

    // Cand utilizatorul a dat conditii, ele sunt eliminatoare: un laptop nou la
    // 4.000 lei nu ajuta la un buget de 2.500, oricat de relevant ar fi.
    if noul_prob <= state.low || (has_cond && meets <= state.low) {
        return Ok(None);
    }
    const COND_OK: f64 = 0.40;
    let verdict = if noul_prob >= high && (!has_cond || meets >= COND_OK) {
        "validat"
    } else {
        "posibil"
    };

    let snippet = {
        let t = if search_text.trim().is_empty() {
            truncated.chars().take(240).collect::<String>()
        } else {
            search_text.split_whitespace().collect::<Vec<_>>().join(" ")
        };
        t.replace('#', " ").chars().take(240).collect()
    };

    Ok(Some(FilteredResult {
        title: if item.title.trim().is_empty() { item.url.clone() } else { item.title },
        url: item.url,
        relevance_score: score,
        score_confidence: score_conf,
        match_confidence: noul_prob,
        conditions_met: meets,
        verdict,
        snippet,
    }))
}

// Descarca pagina. Daca site-ul blocheaza (OLX, altele), incercam prin Keenable.
async fn fetch_page_text(state: &AppState, url: &str) -> String {
    let direct = match state
        .http
        .get(url)
        .timeout(Duration::from_secs(9))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => extract_clean_text(&read_limited(resp).await),
        _ => String::new(),
    };
    if direct.trim().len() >= 200 {
        return direct;
    }

    match state
        .http
        .get("https://api.keenable.ai/v1/fetch/public")
        .header("X-Keenable-Title", "jev-search")
        .query(&[("url", url)])
        .timeout(Duration::from_secs(20))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.json::<KeenableFetch>().await {
            Ok(d) => {
                let text = format!("{} {}", d.title, d.content);
                if text.trim().len() > direct.trim().len() {
                    text
                } else {
                    direct
                }
            }
            Err(_) => direct,
        },
        _ => direct,
    }
}

// Citeste cel mult ~1.5 MB si doar continut text (nu PDF, imagini, arhive)
async fn read_limited(mut resp: reqwest::Response) -> String {
    let is_text = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map_or(true, |v| v.contains("html") || v.starts_with("text/"));
    if !is_text {
        return String::new();
    }
    let mut body = Vec::new();
    while let Ok(Some(chunk)) = resp.chunk().await {
        body.extend_from_slice(&chunk);
        if body.len() > 1_500_000 {
            break;
        }
    }
    String::from_utf8_lossy(&body).into_owned()
}

fn extract_clean_text(html: &str) -> String {
    let document = ScraperHtml::parse_document(html);
    let selector = Selector::parse("title, h1, h2, h3, p, li, td").unwrap();
    let mut text = String::new();
    for el in document.select(&selector) {
        let t = el.text().collect::<Vec<_>>().join(" ");
        let cleaned = t.split_whitespace().collect::<Vec<_>>().join(" ");
        if cleaned.len() > 15 {
            text.push_str(&cleaned);
            text.push('\n');
        }
        if text.len() > 6000 {
            break;
        }
    }
    text
}

async fn index_page() -> Html<&'static str> {
    Html(
        r#"<!DOCTYPE html>
<html lang="ro">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Jev Direct Search</title>
<style>
  body { font-family: system-ui, sans-serif; max-width: 860px; margin: 40px auto; padding: 0 20px; background: #0f172a; color: #f8fafc; }
  h1 { font-size: 1.4rem; margin-bottom: 6px; }
  .sub { color: #94a3b8; font-size: 0.82rem; margin-bottom: 18px; }
  .search-box { display: flex; gap: 10px; margin-bottom: 12px; }
  input[type=text] { flex: 1; padding: 12px 16px; border-radius: 8px; border: 1px solid #334155; background: #1e293b; color: #fff; font-size: 1rem; }
  button { padding: 12px 24px; border-radius: 8px; border: none; background: #3b82f6; color: white; font-weight: 600; cursor: pointer; }
  button:disabled { opacity: 0.6; cursor: wait; }
  .thr { display: flex; align-items: center; gap: 10px; font-size: 0.8rem; color: #94a3b8; margin-bottom: 20px; }
  .thr input { width: 180px; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 16px; margin-bottom: 12px; }
  .card.validat { border-left: 3px solid #22c55e; }
  .card.posibil { border-left: 3px solid #f59e0b; }
  .card a.title { color: #60a5fa; font-size: 1.05rem; font-weight: 600; text-decoration: none; display: block; margin-bottom: 4px; }
  .card a.title:hover { text-decoration: underline; }
  .url { color: #34d399; font-size: 0.82rem; word-break: break-all; margin-bottom: 8px; }
  .meta { font-size: 0.78rem; color: #94a3b8; margin-bottom: 6px; }
  .snippet { font-size: 0.9rem; color: #cbd5e1; line-height: 1.45; }
  .err { background: #451a1a; border: 1px solid #7f1d1d; color: #fecaca; padding: 10px 14px; border-radius: 8px; font-size: 0.82rem; margin-bottom: 14px; word-break: break-all; }
  .empty { color: #94a3b8; font-size: 0.9rem; }
</style>
</head>
<body>
  <h1>Cautare web filtrata cu Jev</h1>
  <div class="sub">Cauta pe web, citeste paginile in paralel, Jev decide ce raspunde exact la cererea ta.</div>
  <div class="search-box">
    <input id="q" type="text" placeholder="Ex: laptop thinkpad 16gb sub 2500 lei / alternator Golf 5 1.9 TDI" onkeydown="if(event.key==='Enter') runSearch()">
    <button id="btn" onclick="runSearch()">Cauta</button>
  </div>
  <div class="thr">
    <label for="thr">Prag Jev pentru "validat":</label>
    <input id="thr" type="range" min="0.3" max="0.95" step="0.05" value="0.8" oninput="document.getElementById('thrv').textContent=(this.value*100).toFixed(0)+'%'">
    <span id="thrv">80%</span>
  </div>
  <div class="search-box">
    <input id="cond" type="text" placeholder="Conditii (optional): pret max 2500 lei, minim 16GB RAM, orice stare" onkeydown="if(event.key==='Enter') runSearch()">
  </div>
  <div style="margin-bottom:14px;font-size:14px;opacity:.85">
    Sursa:
    <select id="src" style="padding:6px 10px;border-radius:8px;border:1px solid #444;background:#1b1b1b;color:#eee">
      <option value="both">Web + OLX</option>
      <option value="olx">Doar OLX</option>
      <option value="web">Doar web</option>
    </select>
  </div>
  <div id="status" style="margin-bottom:16px"></div>
  <div id="results"></div>

<script>
function esc(s) {
  return String(s == null ? '' : s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

async function runSearch() {
  const q = document.getElementById('q').value.trim();
  const btn = document.getElementById('btn');
  if (!q || btn.disabled) return;
  const status = document.getElementById('status');
  const results = document.getElementById('results');
  const thr = parseFloat(document.getElementById('thr').value);
  const cond = document.getElementById('cond').value.trim();
  const src = document.getElementById('src').value;

  btn.disabled = true;
  status.textContent = 'Caut pe web, citesc paginile in paralel si filtrez cu Jev...';
  results.innerHTML = '';

  try {
    const res = await fetch('/api/search', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ query: q, threshold: thr, conditions: cond, source: src })
    });
    if (!res.ok) throw new Error(await res.text());
    const data = await res.json();
    const list = data.results.filter(i => /^https?:\/\//i.test(i.url));

    let msg = `${data.provider}: ${data.found} linkuri | validate: ${data.approved} | posibile: ${data.possible} | respinse: ${data.rejected} | erori: ${data.failed}`;
    status.textContent = msg;

    results.innerHTML = (data.first_error ? `<div class="err">Prima eroare: ${esc(data.first_error)}</div>` : '')
      + (list.length ? '' : '<div class="empty">Niciun rezultat peste prag. Cobori pragul si reincearca.</div>')
      + list.map(item => `
      <div class="card ${esc(item.verdict)}">
        <a class="title" href="${esc(item.url)}" target="_blank" rel="noopener noreferrer">${esc(item.title)}</a>
        <div class="url">${esc(item.url)}</div>
        <div class="meta">Potrivire: ${(item.match_confidence * 100).toFixed(0)}% &nbsp;|&nbsp; Conditii: ${(item.conditions_met * 100).toFixed(0)}% &nbsp;|&nbsp; Calitate: ${item.relevance_score.toFixed(2)}/2.00 &nbsp;|&nbsp; ${esc(item.verdict)}</div>
        <div class="snippet">${esc(item.snippet)}</div>
      </div>
    `).join('');
  } catch (e) {
    status.textContent = 'Eroare la cautare: ' + e.message;
  } finally {
    btn.disabled = false;
  }
}
</script>
</body>
</html>"#,
    )
}

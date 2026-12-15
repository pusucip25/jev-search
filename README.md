# jev-search

A small, local, on-demand search engine that verifies what it finds.

You give it a query — plus optional conditions such as "under 3000 lei, at least 16 GB RAM" — and it:

1. searches the web (keyless Keenable, or Brave if you provide a key) and/or the local listings on OLX,
2. pulls the actual page text (or the structured listing data, for OLX),
3. ranks candidates by structured signals (RAM, model generation, price, freshness),
4. asks **Jev** (TypeSafe's semantic scoring model) how well each candidate really matches, and
5. returns only the ones that survive the judgement, with a confidence score and a verdict.

It runs as a single Rust binary on `127.0.0.1:3000` with a tiny web UI. No account, no telemetry, no cron jobs, no background loop: you start it, search, stop it.

> Honest framing: this is **not** a "better Google". On the open web it is a thin wrapper around a search index plus a semantic filter. Its real value is the vertical case — querying a noisy, structured source like OLX, where the engine can read the data underneath the page, rank by specs, and let a model throw out everything that does not actually meet your conditions.

---

## How I got here (the story)

I was hunting for a ThinkPad on OLX. Google-style search gave me a mess of listing pages and reviews; the built-in OLX search sorts by "relevance", which is not generation, not RAM, not price. Manually, in about a minute, I found better models than the thing I had built. That was the motivation: build the search I actually wanted for buying decisions.

**v1 — search + LLM filter.** A Rust/axum server that takes a query, gets candidates from a web search provider (Keenable public, no key; or Brave with an API key), fetches each page, and asks Jev — TypeSafe's `systemone` endpoint — whether the page answers the query and whether it meets the stated conditions. It worked for a name-search test — a Romanian personal name plus a city — (15 found, 8 kept, including registry and LinkedIn pages), but for product searches it returned sites *about* ThinkPads instead of actual good listings.

**v2 — OLX as a structured source.** OLX has no public API, and headless Chrome gets a 403 from CloudFront while a plain `curl` with a Chrome user-agent gets the page. The search page embeds the whole result set as JSON in `window.__PRERENDERED_STATE__` (52 ads per page). So no browser and no vision is needed: parse the embedded JSON, read fields directly (price, RAM from `params`, `createdTime` / `lastRefreshTime`), and run several requests in parallel — the default relevance order, `created_at:desc` for fresh ads, and `filter_float_price:asc` when a price ceiling is given (cheaper stock at the bottom of the range never appears in relevance order).

**Ranking.** Because OLX does not sort by specs, the engine scores each ad: modern generation keywords (Gen 5-7, Ultra 5/7, "AI"), RAM (16/32 GB, DDR5), condition/price signals, plus a freshness bonus (+2 for ≤ 7 days, +1 for ≤ 30 days). Ads with the requested RAM are taken first, then the rest — the final list is ordered by score, not by OLX.

**What did not work — the vision detour.** A tempting idea was "screenshot the page, let a vision model return JSON, done". Measured on an RTX 3060 12 GB with local models:

| Approach | Result |
|---|---|
| GLM-OCR 0.9B (Ollama) on screenshots | Faithful text/Markdown, ~8–10 s per page — but it is OCR: it understands text, it does not produce structured data. With `format: json` it collapsed to 17 tokens (`{"anunturi":[{"titlu":"373"}]}`). |
| qwen3-vl, direct JSON on a listings page | Correct JSON for 4 cars, but **147.8 s** for one page. Too slow. |
| GLM-OCR → qwen3.8-9b → JSON | 31 s, and only 1 of 4 cars came back. |
| Plain HTTP + tag stripping | 0.5 s per page, 6–16k chars of usable text; OLX JSON embedded in HTML. |

So the vision pipeline was dropped. Pages are fetched as text (with a Keenable fetch fallback when a site blocks direct requests); OLX is read from its embedded JSON. GLM-OCR remains a good option if a page *only* exposes its content as an image — it is just not the right default.

**The cron that was not wanted.** An earlier idea was to run this on a schedule and alert on new listings. It was removed: search should behave like a search — start it when you want, not as a routine. There is no scheduler in this codebase, and nothing is persisted between runs.

---

## Quick start

Requirements: Rust (edition 2021) and a TypeSafe API key for Jev (`TYPESAFE_API_KEY`). Web search itself needs no key — the default provider is Keenable public; `BRAVE_API_KEY` is optional.

```sh
git clone https://github.com/pusucip25/jev-search.git
cd jev-search
cargo build --release

# Linux / macOS
export TYPESAFE_API_KEY="..."
./target/release/jev-search

# Windows
set TYPESAFE_API_KEY=...
target\release\jev-search.exe
```

On Windows you can also run `start.cmd`, which reads the key from `%USERPROFILE%\.typesafe\key` if it is not already in the environment.

Open <http://127.0.0.1:3000>. The binary reads the key from the environment only; no key is stored in this repository.

### API

`POST /api/search`

```json
{
  "query": "thinkpad 16gb",
  "conditions": "sub 3000 lei",
  "source": "olx",
  "threshold": 0.8
}
```

| Field | Values | Notes |
|---|---|---|
| `query` | text (required) | what to look for; a RAM figure like `16gb` is used to prioritize matching ads |
| `conditions` | text (optional) | natural-language constraints, judged by Jev; "sub 3000 lei" / "pret max 3000 lei" also sets a hard price cap on OLX |
| `source` | `both` (default), `olx`, `web` | `olx` = only OLX listings; `web` = only web search; `both` = OLX first, web as filling |
| `threshold` | 0.0–1.0 | overrides the "validated" threshold (default 0.80) |

Response:

```json
{
  "provider": "olx",
  "found": 45,
  "approved": 17,
  "possible": 13,
  "rejected": 15,
  "failed": 0,
  "first_error": null,
  "results": [
    {
      "title": "Laptop Lenovo ThinkPad T14 Gen5, Ultra 7, 16GB RAM, 512GB SSD",
      "url": "https://www.olx.ro/d/oferta/...",
      "relevance_score": 0.93,
      "score_confidence": 0.88,
      "match_confidence": 0.91,
      "conditions_met": 0.84,
      "verdict": "validat",
      "snippet": "... | pret: 2799 Lei | RAM: 16 GB | actualizat acum 2 zile"
    }
  ]
}
```

`verdict` is `validat` (confident match), `posibil` (borderline, shown lower), or absent (dropped). `GET /healthz` returns `ok`.

### Real measurements

- `thinkpad 16gb` (OLX): 18.4 s → 45 found, **11 validated / 31 possible**; top results T14 Gen5, P1 Gen5 i9, E16 Gen4, L14 Gen5, and fresh P1 Gen8 / P16 Gen3 pulled in by the "newest" sort.
- `thinkpad 16gb` + `sub 3000 lei` (OLX): 13.3 s → 45 found, **17 validated**, all under the cap (L15 Gen3, T14s Gen2, E14 Gen7, T14 Gen5, L14 Gen5).
- Name search (a Romanian personal name + city, web+OLX via Jev): 9.2 s → 15 found, 8 kept (registry pages, LinkedIn, own site).

Timings are on a Ryzen 3600X / RTX 3060 machine, 32 GB RAM, with Jev called over the network.

---

## How the judgment works

Jev is called with a `state` (the page text, capped to keep requests small) and three questions:

- `is_relevant` → probability that the page is about what the user asked for,
- `quality_score` → how complete / useful the match is (0–1, plus confidence),
- `meets_conditions` → only when `conditions` is non-empty. Conditions are eliminative: a great laptop at 4000 lei is not an answer to a 2500 lei budget.

With the defaults, `is_relevant <= 0.20` rejects, `>= 0.80` (and conditions, if any, `>= 0.40`) is validated, and anything in between is "possible". The thresholds are named constants in `src/main.rs` (`JEV_HIGH`, `JEV_LOW`), so the behavior is easy to audit rather than hidden in a prompt.

## Repository layout

```
src/main.rs   single-file server: UI, web providers, OLX scraping/ranking, Jev judge
Cargo.toml    axum, tokio, reqwest, scraper, serde, futures
start.cmd     Windows launcher (reads key from env or ~/.typesafe/key)
LICENSE       MIT
```

## Known limits

- **Web search is thin.** Keenable public is rate-limited per IP and returns on the order of a dozen results; Brave gives more if you have a key. That is fine as a backstop next to OLX, not as a Google replacement.
- **Structured parsing exists only for OLX.** The web path is generic (fetch page → strip tags → Jev), so other sites work only through their visible text. Adding another site means adding a parser for its embedded data — that is the point where this becomes a collection of vertical engines rather than one engine.
- **Discovering good listings is the hard part.** Parallel sort orders, structured fields and freshness bonuses close most of the gap versus manual searching, but they are heuristics. If the site changes its HTML or its embedded state, the OLX path breaks; the web fallback (`site:olx.ro`) stays alive but is weaker.
- **It is one machine's tool.** `127.0.0.1` only, no auth, no rate limiting, single user. Do not expose it to the internet as is.
- **Scraping and ToS.** The OLX path fetches public HTML the way a browser would. Check the site's terms and your local rules before running it at scale or for commercial use.
- **The verdict words are Romanian** (`validat` / `posibil`) because that is the language this was built in; they are status strings, not magic.

## License

MIT — see [LICENSE](LICENSE).

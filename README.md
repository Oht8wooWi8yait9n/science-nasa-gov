# NASA Science (`science.nasa.gov`) Onyx Sitemap Pipeline

[![Update NASA Science (science.nasa.gov) Sitemaps](https://github.com/Oht8wooWi8yait9n/science-nasa-gov/actions/workflows/update-sitemap.yml/badge.svg)](https://github.com/Oht8wooWi8yait9n/science-nasa-gov/actions/workflows/update-sitemap.yml)

Automated WordPress VIP sitemap harvester and deterministic SHA-256 hash-sharded flat `<urlset>` XML sitemap generator for **NASA Science** ([https://science.nasa.gov](https://science.nasa.gov)).

---

## 1. Why Modular `<10k` Hash-Sharded Flat Sitemaps?

1. **Nested WordPress Index (`123k+` URLs across `78` Sub-Sitemaps)**:
   - `https://science.nasa.gov/wp-sitemap.xml` is a deeply nested `<sitemapindex>` spanning ~123,500 URLs across 78 sub-sitemaps, mixing high-value mission/division technical pages with taxonomy archives (`science-org`, `category`), image-only galleries, and ephemeral events.
2. **Onyx Timeout & Pruning Safety (`<10,000` URLs per Connector)**:
   - Indexing or pruning >15,000–20,000 URLs in a single Onyx Web Connector risks exceeding Onyx's 6-hour pruning timeout and 7-hour Celery Redis visibility timeout.
   - Partitioning by content domain and **deterministic SHA-256 hash-sharding** keeps every single flat `<urlset>` XML file well below **10,000 URLs** (~3,400–8,400 URLs each) with **zero cross-shard cascade churn** when NASA publishes new pages.
3. **100% Direct Live `science.nasa.gov` URLs (No URL Rewrite Needed)**:
   - `science.nasa.gov` serves clean server-side rendered HTML directly (`HTTP/2 200`), so Onyx crawls official NASA pages natively and every citation links straight to `https://science.nasa.gov/...`.

---

## 2. Live Sitemap Directory

Interactive dashboard: [https://oht8woowi8yait9n.github.io/science-nasa-gov/](https://oht8woowi8yait9n.github.io/science-nasa-gov/)

### Tier 1 — Recommended Core Science & Missions (Highest RAG Signal)
| Sitemap Shard | Scope | Sitemap URL |
| :--- | :--- | :--- |
| **NASA Science Topics & Programs** | SMD divisions, JWST, BPS, Astrophysics, Heliophysics, Planetary, Earth, Lunar hubs | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_topics.xml` |
| **Missions, Scientists, Reference & Learning** | `/mission/*`, `/people/*`, OSDR references, HEAT, SciAct teams, feature guides | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_missions_people_learn.xml` |
| **Mission Articles, Research & Blogs (Parts 1–2)** | `/missions/*`, `/science-research/*`, `/solar-system/*`, `/universe/*`, `/blogs/*` | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_articles_blogs_part1.xml` &bull; `..._part2.xml` |
| **Earth Science & Earth Observatory (Parts 1–2)** | `/earth/*` science reports & Earth Observatory articles | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_earth_part1.xml` &bull; `..._part2.xml` |

### Tier 2 — Specialized Catalogs & Media Archives (Optional Modular Connectors)
| Sitemap Shard | Scope | Sitemap URL |
| :--- | :--- | :--- |
| **NASA Exoplanet Catalog** | `/exoplanet-catalog/*` confirmed exoplanets | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_exoplanets.xml` |
| **Science Resources (Parts 1–2)** | `/resource/*` briefing & data resource pages | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_resources_part1.xml` &bull; `..._part2.xml` |
| **Scientific Visualization Studio (Parts 1–2)** | `/svs/*` GSFC SVS visualization pages | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_svs_part1.xml` &bull; `..._part2.xml` |
| **JPL Photojournal (Parts 1–4)** | `/photojournal/*` mission image briefings | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_photojournal_part1.xml` .. `part4.xml` |
| **Image Articles & Media Assets (Parts 1–3)** | `/image-article/*` & `/asset/*` | `https://oht8woowi8yait9n.github.io/science-nasa-gov/sitemaps/science_images_assets_part1.xml` .. `part3.xml` |

### Complete Compressed Archives & Metadata
- [`science_all_sitemap.xml.gz`](science_all_sitemap.xml.gz) — Complete consolidated XML sitemap (gzip)
- [`science_all_urls.txt.gz`](science_all_urls.txt.gz) — Complete sorted URL list (gzip)
- [`sitemap_index.xml`](sitemap_index.xml) &bull; [`science_catalog.json`](science_catalog.json)

---

## 3. Automated Weekly Updates & Zero-Churn Design

- **Schedule**: GitHub Actions ([`.github/workflows/update-sitemap.yml`](.github/workflows/update-sitemap.yml)) runs weekly every **Sunday at `00:00 UTC`** (plus manual `workflow_dispatch`).
- **Exclusions**: Automatically drops all WordPress taxonomy archives (`science-org`, `category`, `event-type`, `constant-contact-account`, `inomn_type`), ephemeral `event` stubs, `gallery` carousels, utility pages (`/privacy/`, `/uncategorized/`), and non-`science.nasa.gov` URLs.
- **Zero-Churn & Resilience**: Uses deterministic SHA-256 hash-sharding, preserves authoritative WordPress `<lastmod>` timestamps and `generated_at` when unchanged, writes deterministic gzip (`mtime=0`), preserves existing committed sitemaps on transient outages (`--strict` opts into failing), and pushes a 45-day keepalive commit if quiet.

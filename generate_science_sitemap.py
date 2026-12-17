#!/usr/bin/env python3
"""
NASA Science (science.nasa.gov) Sitemap Harvester & Hash-Sharded Onyx Sitemap Generator
=======================================================================================
Dynamically discovers and aggregates all content sub-sitemaps from WordPress VIP's
nested index at https://science.nasa.gov/wp-sitemap.xml (~118k+ live URLs), filters out
taxonomy archives, ephemeral events, image-only galleries, and utility pages, and emits
Onyx-ready flat <urlset> XML sitemaps cleanly partitioned into topical groups with
deterministic SHA-256 hash-sharding (<10,000 URLs per shard to stay well within Onyx's
indexing and pruning timeouts with zero cross-shard cascade churn).

Generates:
  - Tier 1 (Recommended Core Science & Missions — 6 flat <10k sitemaps):
      * sitemaps/science_topics.xml
      * sitemaps/science_missions_people_learn.xml
      * sitemaps/science_articles_blogs_part1.xml .. part2.xml
      * sitemaps/science_earth_part1.xml .. part2.xml
  - Tier 2 (Specialized Catalogs & Media Archives — 12 flat <10k sitemaps):
      * sitemaps/science_exoplanets.xml
      * sitemaps/science_resources_part1.xml .. part2.xml
      * sitemaps/science_svs_part1.xml .. part2.xml
      * sitemaps/science_photojournal_part1.xml .. part4.xml
      * sitemaps/science_images_assets_part1.xml .. part3.xml
  - Complete compressed archives:
      * science_all_sitemap.xml.gz
      * science_all_urls.txt.gz
  - Master metadata & GitHub Pages catalog dashboard:
      * sitemap_index.xml
      * science_catalog.json
      * index.html
"""

from __future__ import annotations

import argparse
import concurrent.futures
import gzip
import hashlib
import html
import json
import os
import re
import socket
import sys
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
import urllib3
import urllib3.util.connection as urllib3_cn

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
urllib3_cn.allowed_gai_family = lambda: socket.AF_INET

SCRIPT_DIR = Path(__file__).resolve().parent
SITEMAPS_DIR = SCRIPT_DIR / "sitemaps"

WP_SITEMAP_INDEX = "https://science.nasa.gov/wp-sitemap.xml"
GH_PAGES_BASE = os.environ.get(
    "GH_PAGES_BASE", "https://oht8woowi8yait9n.github.io/science-nasa-gov"
).rstrip("/")
RAW_GH_BASE = "https://raw.githubusercontent.com/Oht8wooWi8yait9n/science-nasa-gov/main"

XML_NS = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/xml, text/xml, */*;q=0.8",
}

MAX_WORKERS = 4
MAX_RETRIES = 5
MIN_EXPECTED_URLS = 80000

# WordPress post types excluded from RAG sitemaps (archives/carousels/ephemeral event stubs)
EXCLUDED_POST_TYPES = {"event", "gallery"}

# Utility / non-content URL path patterns to exclude
EXCLUDED_PATH_SUBSTRINGS = (
    "/privacy/",
    "/uncategorized/",
    "/contact-us/",
    "/wp-login",
    "/wp-admin",
)

# Bucket definitions: (bucket_key, tier, title, description, num_shards, filename_prefix)
BUCKET_SPECS: list[tuple[str, str, str, str, int, str]] = [
    (
        "topics",
        "Tier 1 — Core Science & Missions",
        "NASA Science Topics & Programs",
        "Core SMD division, program, mission science, Astrophysics, Heliophysics, Planetary Science, Earth Science, and Biological & Physical Sciences topic hubs.",
        1,
        "science_topics",
    ),
    (
        "missions_people_learn",
        "Tier 1 — Core Science & Missions",
        "Missions, Scientists, Reference & Learning",
        "All NASA Science mission pages (/mission/*), scientist profiles (/people/*), OSDR/science references, HEAT resources, Science Activation teams, and feature guides.",
        1,
        "science_missions_people_learn",
    ),
    (
        "articles_blogs",
        "Tier 1 — Core Science & Missions",
        "Mission Articles, Research News & Science Blogs",
        "Substantive science articles across /missions/, /science-research/, /solar-system/, /universe/, /open-science/, /blog/, and /blogs/ (excluding Photojournal, SVS, and Earth Observatory).",
        2,
        "science_articles_blogs",
    ),
    (
        "earth",
        "Tier 1 — Core Science & Missions",
        "Earth Science & Earth Observatory Articles",
        "All /earth/ science reports, Earth Observatory stories, climate, atmosphere, cryosphere, and remote-sensing articles.",
        2,
        "science_earth",
    ),
    (
        "exoplanets",
        "Tier 2 — Specialized Catalogs & Media",
        "NASA Exoplanet Catalog",
        "Complete catalog of confirmed exoplanets (/exoplanet-catalog/*).",
        1,
        "science_exoplanets",
    ),
    (
        "resources",
        "Tier 2 — Specialized Catalogs & Media",
        "Science Multimedia & Briefing Resources",
        "Curated /resource/ pages covering planetary, lunar, solar, astrophysics, and Earth data resources.",
        2,
        "science_resources",
    ),
    (
        "svs",
        "Tier 2 — Specialized Catalogs & Media",
        "Scientific Visualization Studio (SVS)",
        "NASA GSFC Scientific Visualization Studio data visualization and simulation pages (/svs/*).",
        2,
        "science_svs",
    ),
    (
        "photojournal",
        "Tier 2 — Specialized Catalogs & Media",
        "JPL Photojournal Archive",
        "Planetary & space mission Photojournal image briefings (/photojournal/*).",
        4,
        "science_photojournal",
    ),
    (
        "images_assets",
        "Tier 2 — Specialized Catalogs & Media",
        "Image Articles & Media Assets",
        "APOD / Hubble / mission image articles (/image-article/*) and STMA media asset pages (/asset/*).",
        3,
        "science_images_assets",
    ),
]

_thread_local = threading.local()


def get_session() -> requests.Session:
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update(HEADERS)
        _thread_local.session = sess
    return sess


def fetch_xml_with_retry(url: str) -> bytes:
    last_err: Exception | str = "unknown error"
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = get_session().get(url, timeout=(10, 30))
            if r.status_code == 200 and r.content:
                return r.content
            last_err = f"HTTP {r.status_code}"
        except Exception as exc:
            last_err = exc
        if attempt < MAX_RETRIES:
            time.sleep(min(1.5 * (2 ** (attempt - 1)), 12.0))
    raise RuntimeError(f"Failed GET {url} after {MAX_RETRIES} attempts: {last_err}")


def normalize_lastmod(raw: str | None) -> str:
    if not raw:
        return ""
    m = re.match(r"^(\d{4}-\d{2}-\d{2})", raw.strip())
    return m.group(1) if m else ""


def classify_url(post_type: str, url: str) -> str | None:
    parsed = urllib.parse.urlparse(url)
    if parsed.netloc.lower() != "science.nasa.gov":
        return None
    path_low = parsed.path.lower()
    if any(bad in path_low for bad in EXCLUDED_PATH_SUBSTRINGS):
        return None

    if post_type == "topic":
        return "topics"
    if post_type in ("mission", "people", "heat", "sciact-team", "page", "reference", "feature"):
        return "missions_people_learn"
    if post_type == "exoplanet":
        return "exoplanets"
    if post_type == "resource":
        return "resources"
    if post_type in ("image-article", "stma"):
        return "images_assets"
    if post_type == "nasa-blog":
        return "articles_blogs"
    if post_type == "post":
        if path_low.startswith("/photojournal/"):
            return "photojournal"
        if path_low.startswith("/svs/"):
            return "svs"
        if path_low.startswith("/earth/"):
            return "earth"
        return "articles_blogs"
    # Any future unknown WordPress post type defaults cleanly into articles_blogs
    return "articles_blogs"


def hash_shard(url: str, num_shards: int) -> int:
    if num_shards <= 1:
        return 0
    digest = hashlib.sha256(url.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % num_shards


def write_if_changed(path: Path, content: str) -> bool:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file():
        try:
            if path.read_text(encoding="utf-8") == content:
                return False
        except Exception:
            pass
    path.write_text(content, encoding="utf-8")
    return True


def write_gzip_deterministic(path: Path, data: bytes) -> bool:
    """Write a deterministic gzip archive (mtime=0) only if payload changed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file():
        try:
            with gzip.open(path, "rb") as fin:
                if fin.read() == data:
                    return False
        except Exception:
            pass
    with open(path, "wb") as raw_out:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_out, mtime=0) as gz:
            gz.write(data)
    return True


def build_flat_sitemap_xml(items: list[tuple[str, str]]) -> str:
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">',
    ]
    for loc, lm in items:
        if lm:
            lines.append(f"  <url><loc>{html.escape(loc)}</loc><lastmod>{html.escape(lm)}</lastmod></url>")
        else:
            lines.append(f"  <url><loc>{html.escape(loc)}</loc></url>")
    lines.append("</urlset>\n")
    xml_text = "\n".join(lines)
    ET.fromstring(xml_text.encode("utf-8"))
    return xml_text


def build_sitemap_index_xml(shard_meta: list[dict[str, Any]]) -> str:
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">',
    ]
    for sm in shard_meta:
        lines.append("  <sitemap>")
        lines.append(f"    <loc>{html.escape(sm['gh_pages_url'])}</loc>")
        if sm.get("lastmod"):
            lines.append(f"    <lastmod>{html.escape(sm['lastmod'])}</lastmod>")
        lines.append("  </sitemap>")
    lines.append("</sitemapindex>\n")
    xml_text = "\n".join(lines)
    ET.fromstring(xml_text.encode("utf-8"))
    return xml_text


def render_index_html(total_urls: int, shard_meta: list[dict[str, Any]], post_type_counts: dict[str, int]) -> str:
    tiers: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for sm in shard_meta:
        tiers[sm["tier"]].append(sm)

    tier_sections = []
    for tier_name, items in tiers.items():
        tier_total = sum(x["url_count"] for x in items)
        rows = []
        for x in items:
            rows.append(
                "<tr>"
                f"<td><strong>{html.escape(x['label'])}</strong><div class='small'>{html.escape(x['description'])}</div></td>"
                f"<td><strong>{x['url_count']:,}</strong></td>"
                f"<td>{html.escape(x['lastmod'] or '—')}</td>"
                f"<td><a href='{html.escape(x['rel_path'])}'><code>{html.escape(x['rel_path'])}</code></a></td>"
                "</tr>"
            )
        tier_sections.append(
            f"<div class='card'><h2>{html.escape(tier_name)} ({tier_total:,} URLs across {len(items)} shards)</h2>"
            "<table><thead><tr><th>Sitemap Shard</th><th style='width:95px;'>URLs</th>"
            "<th style='width:110px;'>Latest Mod</th><th style='width:310px;'>Flat XML Sitemap</th></tr></thead>"
            f"<tbody>{''.join(rows)}</tbody></table></div>"
        )

    pt_badges = "".join(
        f"<span class='badge'>{html.escape(k)}: {v:,}</span>"
        for k, v in sorted(post_type_counts.items(), key=lambda kv: -kv[1])
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>NASA Science (science.nasa.gov) Onyx Sitemap Hub</title>
  <style>
    :root {{ --bg:#0b1120; --card:#1e293b; --alt:#0f172a; --border:#334155; --text:#f8fafc; --muted:#94a3b8; --accent:#38bdf8; }}
    * {{ box-sizing:border-box; }}
    body {{ margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; background:var(--bg); color:var(--text); line-height:1.6; }}
    .container {{ max-width:1140px; margin:0 auto; padding:28px 20px 60px; }}
    a {{ color:var(--accent); text-decoration:none; }} a:hover {{ text-decoration:underline; }}
    h1 {{ margin:0 0 8px; font-size:1.8rem; color:#fff; }}
    h2 {{ margin:0 0 12px; font-size:1.2rem; color:#e2e8f0; border-bottom:1px solid var(--border); padding-bottom:8px; }}
    .meta {{ color:var(--muted); margin-bottom:18px; }}
    .card {{ background:var(--card); border:1px solid var(--border); border-radius:10px; padding:20px 22px; margin-bottom:18px; }}
    .stats {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(190px,1fr)); gap:12px; margin:16px 0 22px; }}
    .stat {{ background:var(--alt); border:1px solid var(--border); border-radius:8px; padding:14px 16px; }}
    .stat .n {{ font-size:1.55rem; font-weight:700; color:#fff; }} .stat .l {{ font-size:0.84rem; color:var(--muted); }}
    .badges {{ display:flex; flex-wrap:wrap; gap:8px; margin-top:10px; }}
    .badge {{ background:var(--alt); border:1px solid var(--border); border-radius:999px; padding:3px 10px; font-size:0.8rem; }}
    table {{ width:100%; border-collapse:collapse; font-size:0.9rem; }}
    th, td {{ text-align:left; padding:10px; border-bottom:1px solid var(--border); vertical-align:top; }}
    th {{ color:var(--muted); font-weight:600; }}
    code {{ background:var(--alt); padding:2px 6px; border-radius:4px; font-size:0.84rem; color:#7dd3fc; }}
    .small {{ font-size:0.83rem; color:var(--muted); margin-top:2px; }}
  </style>
</head>
<body>
  <div class="container">
    <h1>NASA Science (science.nasa.gov) — Onyx Sitemap Hub</h1>
    <div class="meta">
      Clean, flat <code>&lt;urlset&gt;</code> XML sitemaps dynamically aggregated from
      <a href="{WP_SITEMAP_INDEX}">science.nasa.gov/wp-sitemap.xml</a>, filtered to exclude taxonomy archives,
      ephemeral event stubs, and image-only galleries, and partitioned via deterministic SHA-256 hash-sharding
      (&lt;10,000 URLs per shard) for fast, timeout-free Onyx Web Connector indexing and pruning.
    </div>

    <div class="stats">
      <div class="stat"><div class="n">{total_urls:,}</div><div class="l">Total Curated Content URLs</div></div>
      <div class="stat"><div class="n">{len(shard_meta)}</div><div class="l">Flat &lt;10k Onyx Sitemaps</div></div>
      <div class="stat"><div class="n">{max(x['url_count'] for x in shard_meta):,}</div><div class="l">Largest Single Shard</div></div>
      <div class="stat"><div class="n">100%</div><div class="l">Direct Live science.nasa.gov URLs</div></div>
    </div>

    {"".join(tier_sections)}

    <div class="card">
      <h2>Source WordPress Content Type Breakdown</h2>
      <div class="badges">{pt_badges}</div>
      <p class="small" style="margin-top:14px;">
        Complete compressed archives: <a href="science_all_sitemap.xml.gz"><code>science_all_sitemap.xml.gz</code></a> &bull;
        <a href="science_all_urls.txt.gz"><code>science_all_urls.txt.gz</code></a> &bull;
        <a href="sitemap_index.xml"><code>sitemap_index.xml</code></a> &bull;
        <a href="science_catalog.json"><code>science_catalog.json</code></a>
      </p>
    </div>
  </div>
</body>
</html>
"""


def harvest_wp_sitemaps() -> tuple[dict[str, dict[str, str]], Counter[str], int]:
    """Fetch science.nasa.gov/wp-sitemap.xml and all content sub-sitemaps."""
    idx_bytes = fetch_xml_with_retry(WP_SITEMAP_INDEX)
    idx_root = ET.fromstring(idx_bytes)
    all_subs = [el.text.strip() for el in idx_root.findall(f".//{XML_NS}loc") if el.text]

    content_subs: list[tuple[str, str]] = []
    for u in all_subs:
        fname = u.rsplit("/", 1)[-1]
        m = re.match(r"wp-sitemap-(posts|taxonomies)-(.+?)-\d+\.xml$", fname)
        if not m:
            continue
        kind, post_type = m.group(1), m.group(2)
        if kind != "posts" or post_type in EXCLUDED_POST_TYPES:
            continue
        content_subs.append((post_type, u))

    print(
        f"[*] Discovered {len(all_subs)} total sub-sitemaps; "
        f"fetching {len(content_subs)} content sub-sitemaps across {MAX_WORKERS} workers..."
    )

    def _worker(pair: tuple[str, str]) -> tuple[str, list[tuple[str, str]]]:
        pt, sub_url = pair
        raw = fetch_xml_with_retry(sub_url)
        rt = ET.fromstring(raw)
        rows: list[tuple[str, str]] = []
        for ue in rt.findall(f"{XML_NS}url"):
            le = ue.find(f"{XML_NS}loc")
            lm = ue.find(f"{XML_NS}lastmod")
            if le is not None and le.text:
                rows.append((le.text.strip(), normalize_lastmod(lm.text if lm is not None else None)))
        return pt, rows

    # bucket -> {url: lastmod}
    by_bucket: dict[str, dict[str, str]] = defaultdict(dict)
    post_type_counts: Counter[str] = Counter()
    seen_global: dict[str, tuple[str, str]] = {}

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        for pt, rows in ex.map(_worker, content_subs):
            for loc, lm in rows:
                bucket = classify_url(pt, loc)
                if not bucket:
                    continue
                if loc in seen_global:
                    prev_bucket, prev_lm = seen_global[loc]
                    if lm > prev_lm:
                        by_bucket[prev_bucket][loc] = lm
                        seen_global[loc] = (prev_bucket, lm)
                    continue
                seen_global[loc] = (bucket, lm)
                by_bucket[bucket][loc] = lm
                post_type_counts[pt] += 1

    return by_bucket, post_type_counts, len(content_subs)


def main() -> int:
    parser = argparse.ArgumentParser(description="Harvest science.nasa.gov sitemaps and build <10k Onyx shards.")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Fail non-zero if science.nasa.gov is transiently unreachable instead of preserving existing sitemaps.",
    )
    args = parser.parse_args()

    t0 = time.time()
    catalog_path = SCRIPT_DIR / "science_catalog.json"
    existing_ready = catalog_path.is_file() and SITEMAPS_DIR.is_dir() and any(SITEMAPS_DIR.glob("*.xml"))

    prev_catalog: dict[str, Any] = {}
    if catalog_path.is_file():
        try:
            prev_catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
        except Exception:
            prev_catalog = {}

    try:
        by_bucket, post_type_counts, sub_count = harvest_wp_sitemaps()
    except Exception as exc:
        if existing_ready and not args.strict:
            print(
                f"[!] WARNING: science.nasa.gov sitemap harvest failed ({exc}). "
                "Preserving existing committed sitemaps unchanged (pass --strict to fail on outage)."
            )
            return 0
        print(f"[!] FATAL: Harvest failed: {exc}", file=sys.stderr)
        return 1

    total_urls = sum(len(v) for v in by_bucket.values())
    if total_urls < MIN_EXPECTED_URLS:
        if existing_ready and not args.strict:
            print(
                f"[!] WARNING: Only harvested {total_urls:,} URLs (minimum {MIN_EXPECTED_URLS:,}). "
                "Preserving existing committed sitemaps unchanged."
            )
            return 0
        print(
            f"[!] FATAL: Only harvested {total_urls:,} URLs (minimum {MIN_EXPECTED_URLS:,}).",
            file=sys.stderr,
        )
        return 1

    SITEMAPS_DIR.mkdir(parents=True, exist_ok=True)
    shard_meta: list[dict[str, Any]] = []
    expected_files: set[str] = set()
    changed_files = 0
    all_items: list[tuple[str, str]] = []

    for bucket_key, tier, title, desc, num_shards, prefix in BUCKET_SPECS:
        bucket_map = by_bucket.get(bucket_key, {})
        shards: list[list[tuple[str, str]]] = [[] for _ in range(num_shards)]
        for url, lm in bucket_map.items():
            shards[hash_shard(url, num_shards)].append((url, lm))
            all_items.append((url, lm))

        for idx, shard_items in enumerate(shards, start=1):
            shard_items.sort(key=lambda pair: pair[0])
            fname = f"{prefix}.xml" if num_shards == 1 else f"{prefix}_part{idx}.xml"
            label = title if num_shards == 1 else f"{title} (Part {idx} of {num_shards})"
            rel_path = f"sitemaps/{fname}"
            expected_files.add(fname)

            xml_text = build_flat_sitemap_xml(shard_items)
            if write_if_changed(SITEMAPS_DIR / fname, xml_text):
                changed_files += 1

            latest_lm = max((lm for _, lm in shard_items if lm), default="")
            shard_meta.append({
                "bucket": bucket_key,
                "tier": tier,
                "label": label,
                "description": desc,
                "rel_path": rel_path,
                "gh_pages_url": f"{GH_PAGES_BASE}/{rel_path}",
                "raw_github_url": f"{RAW_GH_BASE}/{rel_path}",
                "url_count": len(shard_items),
                "lastmod": latest_lm,
            })

    # Prune any obsolete shard XML files
    for old in SITEMAPS_DIR.glob("*.xml"):
        if old.name not in expected_files:
            old.unlink()
            changed_files += 1

    # Build deterministic complete compressed archives
    all_items.sort(key=lambda pair: pair[0])
    all_xml_bytes = build_flat_sitemap_xml(all_items).encode("utf-8")
    all_txt_bytes = ("\n".join(u for u, _ in all_items) + "\n").encode("utf-8")
    if write_gzip_deterministic(SCRIPT_DIR / "science_all_sitemap.xml.gz", all_xml_bytes):
        changed_files += 1
    if write_gzip_deterministic(SCRIPT_DIR / "science_all_urls.txt.gz", all_txt_bytes):
        changed_files += 1

    # Write sitemap_index.xml & index.html
    if write_if_changed(SCRIPT_DIR / "sitemap_index.xml", build_sitemap_index_xml(shard_meta)):
        changed_files += 1
    if write_if_changed(
        SCRIPT_DIR / "index.html",
        render_index_html(total_urls, shard_meta, dict(post_type_counts)),
    ):
        changed_files += 1

    # Write science_catalog.json (preserve generated_at if zero content changes!)
    catalog_body = {
        "source_index": WP_SITEMAP_INDEX,
        "content_sub_sitemaps_fetched": sub_count,
        "total_urls": total_urls,
        "total_shards": len(shard_meta),
        "post_types": dict(sorted(post_type_counts.items())),
        "shards": shard_meta,
    }
    prev_body = {k: v for k, v in prev_catalog.items() if k != "generated_at"}
    if changed_files == 0 and prev_body == catalog_body and prev_catalog.get("generated_at"):
        generated_at = prev_catalog["generated_at"]
    else:
        generated_at = datetime.now(timezone.utc).isoformat()

    write_if_changed(
        catalog_path,
        json.dumps({"generated_at": generated_at, **catalog_body}, indent=2) + "\n",
    )

    elapsed = time.time() - t0
    print(
        f"[+] Completed in {elapsed:.1f}s | {total_urls:,} unique science.nasa.gov URLs "
        f"across {len(shard_meta)} flat <10k shards (max shard={max(x['url_count'] for x in shard_meta):,}, "
        f"files updated={changed_files})."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

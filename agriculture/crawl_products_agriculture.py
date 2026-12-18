"""Crawl made-in-china product detail pages from agriculture/link.csv.

Detail-page logic is ported from made_in_china_dag.py (crawl_single_page and
its extract_* helpers), without the Airflow / Postgres / S3 parts:
  - 3 page templates (old, new, and the ".pro-name h1" one)
  - a product that redirects away from its own url is "sold" and not retried
  - a fresh tab per product inside one browser context

The url list is split into --parts contiguous shards and this run crawls shard
--part (1-based). Per part, in agriculture/output/:
  product_<part>.csv      crawled rows, appended one by one
  sold_links_<part>.csv   urls of sold products
  retry_links_<part>.csv  urls that still failed after the retry pass
Re-running resumes: urls already in the product or sold file are skipped.

Run from the repo root:
    python agriculture/crawl_products_agriculture.py --part 1 --parts 6
"""

import argparse
import asyncio
import hashlib
import json
import os
import re
import sys
from datetime import datetime
from urllib.parse import urlparse

import pandas as pd
from playwright.async_api import async_playwright

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
sys.stderr.reconfigure(encoding="utf-8", errors="replace")

HERE = os.path.dirname(os.path.abspath(__file__))
INPUT_FILE = os.path.join(HERE, "link.csv")
OUTPUT_DIR = os.path.join(HERE, "output")

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

FIELDNAMES = [
    "url",
    "info_key",
    "update_time",
    "name",
    "category",
    "brand",
    "model",
    "year",
    "hours",
    "country",
    "condition",
    "power_type",
    "price",
    "currency",
    "images",
    "company_url",
    "vendor_name",
]


# --------------------- Utilities ---------------------
def generate_info_key(link: str) -> str:
    return hashlib.sha512(link.encode("utf-8")).hexdigest()


def clean_text(value):
    if value is None:
        return None
    return re.sub(r"\s+", " ", str(value)).strip()


def _normalize_url(value):
    """Drop scheme/query/fragment and the trailing "/" to compare 2 urls."""
    parsed = urlparse(value or "")
    return f"{parsed.netloc.lower()}{parsed.path.rstrip('/')}"


def read_urls(path):
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return []
    try:
        return pd.read_csv(path, usecols=["url"])["url"].dropna().astype(str).tolist()
    except Exception:
        return []


def append_rows(rows, path, columns):
    if not rows:
        return
    file_exists = os.path.exists(path) and os.path.getsize(path) > 0
    pd.DataFrame(rows, columns=columns).to_csv(
        path, mode="a", header=not file_exists, index=False, encoding="utf-8-sig", lineterminator="\n"
    )


def write_url_file(urls, path):
    """Rewrite a url list file; remove it when the list is empty."""
    urls = list(dict.fromkeys(urls))
    if not urls:
        if os.path.exists(path):
            os.remove(path)
        return
    pd.DataFrame({"url": urls}).to_csv(path, index=False, encoding="utf-8-sig", lineterminator="\n")


# --------------------- Extractors (from made_in_china_dag.py) ---------------------
async def extract_product_json(page):
    scripts = await page.eval_on_selector_all(
        "script[type='application/ld+json']", "els => els.map(el => el.textContent)"
    )
    for raw in scripts:
        raw = raw.strip()
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict) and data.get("@type") == "Product":
            return data
    return {}


async def extract_product_name(page):
    el = await page.query_selector("h1.J-baseInfo-name") or await page.query_selector(".pro-name h1")
    return clean_text(await el.inner_text()) if el else ""


async def extract_category(page):
    # scoped to the breadcrumb bar, since some templates reuse the same
    # sr-QPWords-cont/sr-QPWords-item classes for an unrelated "hot searches" widget
    texts = await page.eval_on_selector_all(
        ".detail-top-bar .sr-QPWords-cont li.sr-QPWords-item a", "els => els.map(el => el.innerText.trim())"
    )
    if texts:
        return texts[-1]

    # 3rd template: plain breadcrumb, no sr-QPWords wrapper
    texts = await page.eval_on_selector_all(".top-box .crumb a", "els => els.map(el => el.innerText.trim())")
    return texts[-1] if texts else ""


async def extract_pairs_by_next_sibling(page, label_selector):
    pairs = await page.eval_on_selector_all(
        label_selector,
        """els => els.map(el => ({
            label: el.innerText.trim(),
            value: el.nextElementSibling ? el.nextElementSibling.innerText.trim() : ''
        }))""",
    )
    return {pair["label"]: pair["value"] for pair in pairs if pair["label"]}


async def extract_basic_info(page):
    # old template: label/value wrapped together in one div
    items = await page.eval_on_selector_all(
        ".basic-info-list .bsc-item",
        """els => els.map(el => ({
            label: el.querySelector('.bac-item-label') ? el.querySelector('.bac-item-label').innerText.trim() : '',
            value: el.querySelector('.bac-item-value') ? el.querySelector('.bac-item-value').innerText.trim() : ''
        }))""",
    )
    info = {item["label"]: item["value"] for item in items if item["label"]}
    if info:
        return info

    # new template: <dt class="product-attrs-label">/<dd class="product-attrs-value"> siblings
    return await extract_pairs_by_next_sibling(page, "dt.product-attrs-label")


async def extract_gallery_images(page):
    raw_srcs = await page.eval_on_selector_all(
        ".sr-proMainInfo-slide-pic.J-pic-list-wrap .J-pic-large-item[fsrc]",
        "els => els.map(el => el.getAttribute('fsrc'))",
    )
    if not raw_srcs:
        # 3rd template: fsrc is just a "#" placeholder, real image is on the <img> itself
        raw_srcs = await page.eval_on_selector_all(
            "#pic-list .item img[src]", "els => els.map(el => el.getAttribute('src'))"
        )

    images = []
    for src in raw_srcs:
        if not src:
            continue
        if src.startswith("//"):
            src = "https:" + src
        images.append(src)
    return list(dict.fromkeys(images))


async def extract_company_url(page):
    handle = await page.query_selector(".title-txt a")
    if handle:
        return await handle.get_attribute("href") or ""

    # 3rd template: company name/link lives in the sidebar com-info box
    handle = await page.query_selector(".com-info .com-name a")
    return (await handle.get_attribute("href") or "") if handle else ""


VENDOR_NAME_SELECTORS = [".sr-side-contSupplier-name", ".sr-sendMsg-name", ".J-async-freeInquiryUserInfo"]

# ".J-async-freeInquiryUserInfo" (3rd template) is attached to the DOM empty and
# filled in by a later async call, so waiting for state="attached" resolves
# before the name text actually exists. Poll for non-empty text instead.
_WAIT_NONEMPTY_TEXT_JS = """
(selectors) => {
    for (const sel of selectors) {
        const el = document.querySelector(sel);
        if (el && el.innerText && el.innerText.trim()) return el.innerText.trim();
    }
    return null;
}
"""


async def extract_vendor_name(page):
    # old template: sidebar contact box; new template: bottom inquiry form recipient;
    # 3rd template: quick-inquiry form's "To:" recipient (async-loaded)
    try:
        result = await page.wait_for_function(_WAIT_NONEMPTY_TEXT_JS, arg=VENDOR_NAME_SELECTORS, timeout=15000)
        return (await result.json_value()) or ""
    except Exception:
        return ""


# --------------------- Crawl ---------------------
async def crawl_single_page(page, url):
    """Return (data, sold). Raises on any error other than "sold"."""
    await page.goto(url, wait_until="domcontentloaded", timeout=30000)
    try:
        # ".pro-name h1" covers the 3rd page template made-in-china serves for some listings
        await page.wait_for_selector("h1.J-baseInfo-name, .pro-name h1", state="attached", timeout=15000)
    except Exception:
        # Sold product: the site redirects to a listing page, so there is no
        # product name -> mark it sold instead of retrying forever.
        if _normalize_url(page.url) != _normalize_url(url):
            return None, True
        raise

    product = await extract_product_json(page)
    offers = product.get("offers") or {}
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    images = product.get("image") or []
    if isinstance(images, str):
        images = [images]
    if not images:
        images = await extract_gallery_images(page)

    basic_info = await extract_basic_info(page)

    data = {
        "url": url,
        "info_key": generate_info_key(url),
        "update_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "name": await extract_product_name(page),
        "category": await extract_category(page),
        "brand": basic_info.get("Engine Brand") or basic_info.get("Trademark", ""),
        "model": basic_info.get("Model NO.") or basic_info.get("Model", ""),
        "year": basic_info.get("Year", ""),
        "hours": basic_info.get("Working Hours", ""),
        "country": basic_info.get("Origin", ""),
        "condition": basic_info.get("Condition", ""),
        "power_type": basic_info.get("Power Type", ""),
        "price": offers.get("price", ""),
        "currency": offers.get("priceCurrency", ""),
        "images": list(dict.fromkeys([img for img in images if img])),
        "company_url": await extract_company_url(page),
        "vendor_name": await extract_vendor_name(page),
    }
    if not data["name"]:
        raise ValueError("missing product name")
    return data, False


async def crawl_urls(urls, product_path, sold_path, delay, headless):
    """Crawl urls, appending each result as soon as it is known (so a killed
    run loses nothing). Returns the urls that failed."""
    failed_urls = []
    saved = sold = 0

    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=headless)
        context = await browser.new_context(user_agent=USER_AGENT)

        for idx, url in enumerate(urls, 1):
            print(f"[{idx}/{len(urls)}] {url}")
            page = await context.new_page()
            try:
                data, is_sold = await crawl_single_page(page, url)
                if is_sold:
                    sold += 1
                    append_rows([{"url": url}], sold_path, ["url"])
                    print(f"  sold (redirected to {page.url})")
                else:
                    saved += 1
                    append_rows([data], product_path, FIELDNAMES)
            except Exception as exc:
                failed_urls.append(url)
                print(f"  error: {exc}")
            finally:
                if not page.is_closed():
                    await page.close()
            if delay:
                await asyncio.sleep(delay)

        await context.close()
        await browser.close()

    print(f"Pass done: saved={saved}, sold={sold}, failed={len(failed_urls)}")
    return failed_urls


def load_shard(part, parts, limit):
    urls = pd.read_csv(INPUT_FILE)["url"].dropna().astype(str).unique().tolist()
    size = -(-len(urls) // parts)  # ceil division
    shard = urls[(part - 1) * size: part * size]
    if limit:
        shard = shard[:limit]
    print(f"Shard {part}/{parts}: {len(shard)} of {len(urls)} urls")
    return shard


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--part", type=int, default=1)
    parser.add_argument("--parts", type=int, default=1)
    parser.add_argument("--limit", type=int, default=0, help="only crawl the first N urls of the shard")
    parser.add_argument("--delay", type=float, default=1.0, help="seconds to wait between products")
    parser.add_argument("--headed", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.part <= args.parts:
        parser.error("--part must be between 1 and --parts")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    product_path = os.path.join(OUTPUT_DIR, f"product_{args.part}.csv")
    sold_path = os.path.join(OUTPUT_DIR, f"sold_links_{args.part}.csv")
    retry_path = os.path.join(OUTPUT_DIR, f"retry_links_{args.part}.csv")

    urls = load_shard(args.part, args.parts, args.limit)
    done = set(read_urls(product_path)) | set(read_urls(sold_path))
    todo = [url for url in urls if url not in done]
    print(f"{len(urls) - len(todo)} already done, {len(todo)} left to crawl")

    failed = []
    if todo:
        failed = asyncio.run(crawl_urls(todo, product_path, sold_path, args.delay, not args.headed))
        if failed:
            print(f"\nRetrying {len(failed)} failed urls...\n")
            failed = asyncio.run(crawl_urls(failed, product_path, sold_path, args.delay, not args.headed))

    write_url_file(failed, retry_path)
    if failed:
        print(f"{len(failed)} urls still failed, saved to {retry_path}")


if __name__ == "__main__":
    main()

"""
Production-Ready Asynchronous Web Crawler
========================================

Features:
- Async crawling using asyncio + aiohttp
- Windows-safe (no signal handler usage)
- Concurrency control via semaphore
- Retry with exponential backoff
- URL normalization & deduplication
- Depth-limited crawling
- Domain restriction
- Graceful Ctrl+C shutdown
- Structured logging

Use cases:
- Website crawling
- AppSec recon
- Bug bounty endpoint discovery
"""

import asyncio
import aiohttp
import logging
import time

from bs4 import BeautifulSoup
from urllib.parse import urljoin, urldefrag, urlparse

# -----------------------------
# CONFIGURATION
# -----------------------------

START_URL = "https://appsecco.com"   # 🔁 Change target here
MAX_DEPTH = 3                       # Max crawl depth
MAX_CONCURRENCY = 10                # Parallel requests
REQUEST_TIMEOUT = 10                # Seconds
RETRY_COUNT = 3                     # Retry attempts
RATE_LIMIT_DELAY = 0.5              # Delay between requests
USER_AGENT = "SecureCrawler/1.0 (+security-testing)"

# Restrict crawler to same domain
ALLOWED_DOMAIN = urlparse(START_URL).netloc


# -----------------------------
# LOGGING CONFIGURATION
# -----------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)


# -----------------------------
# WEB CRAWLER CLASS
# -----------------------------

class WebCrawler:
    def __init__(self):
        # Set of visited URLs to prevent duplicates
        self.visited = set()

        # Semaphore limits concurrent HTTP requests
        self.semaphore = asyncio.Semaphore(MAX_CONCURRENCY)

        # aiohttp session (initialized in start())
        self.session = None

        # Shutdown flag for graceful exit
        self.shutdown = False


    async def fetch(self, url: str) -> str | None:
        """
        Fetch HTML content of a URL with retry & timeout logic.
        """
        for attempt in range(RETRY_COUNT):
            if self.shutdown:
                return None

            try:
                async with self.semaphore:
                    async with self.session.get(
                        url,
                        timeout=REQUEST_TIMEOUT
                    ) as response:

                        # Process only valid HTML responses
                        if (
                            response.status == 200 and
                            "text/html" in response.headers.get("Content-Type", "")
                        ):
                            return await response.text()

            except asyncio.TimeoutError:
                logging.warning(f"Timeout while fetching: {url}")
            except Exception as e:
                logging.warning(f"Error fetching {url}: {e}")

            # Exponential backoff before retry
            await asyncio.sleep(2 ** attempt)

        return None


    def normalize_url(self, base_url: str, link: str) -> str | None:
        """
        Normalize and validate extracted URLs.
        """
        # Convert relative URL to absolute
        url = urljoin(base_url, link)

        # Remove fragment (#section)
        url = urldefrag(url).url

        parsed = urlparse(url)

        # Only allow HTTP/HTTPS
        if parsed.scheme not in ("http", "https"):
            return None

        # Restrict crawling to target domain
        if parsed.netloc != ALLOWED_DOMAIN:
            return None

        return url


    async def extract_links(self, html: str, base_url: str) -> set[str]:
        """
        Extract all valid anchor links from HTML.
        """
        soup = BeautifulSoup(html, "html.parser")
        links = set()

        for tag in soup.find_all("a", href=True):
            normalized = self.normalize_url(base_url, tag["href"])
            if normalized:
                links.add(normalized)

        return links


    async def crawl(self, url: str, depth: int):
        """
        Recursively crawl URLs up to MAX_DEPTH.
        """
        if self.shutdown:
            return

        if depth > MAX_DEPTH or url in self.visited:
            return

        self.visited.add(url)
        logging.info(f"[Depth {depth}] Crawling: {url}")

        html = await self.fetch(url)
        if not html:
            return

        # 🔐 SECURITY EXTENSION POINT
        # - Form extraction
        # - API endpoint discovery
        # - JS file collection
        # - Parameter mining

        links = await self.extract_links(html, url)

        # Rate limiting
        await asyncio.sleep(RATE_LIMIT_DELAY)

        # Schedule crawling of child URLs
        tasks = [
            self.crawl(link, depth + 1)
            for link in links
            if link not in self.visited
        ]

        await asyncio.gather(*tasks, return_exceptions=True)


    async def start(self):
        """
        Initialize HTTP session and start crawling.
        """
        headers = {"User-Agent": USER_AGENT}

        async with aiohttp.ClientSession(headers=headers) as self.session:
            await self.crawl(START_URL, 0)


    def stop(self):
        """
        Gracefully stop crawling.
        """
        logging.warning("Stopping crawler...")
        self.shutdown = True


# -----------------------------
# APPLICATION ENTRY POINT
# -----------------------------

async def main():
    crawler = WebCrawler()
    start_time = time.time()

    try:
        await crawler.start()
    except KeyboardInterrupt:
        # Windows-safe graceful shutdown
        crawler.stop()
    finally:
        logging.info(f"Crawl finished in {time.time() - start_time:.2f} seconds")
        logging.info(f"Total URLs visited: {len(crawler.visited)}")


if __name__ == "__main__":
    asyncio.run(main())

import re

from bs4 import BeautifulSoup

from common.url_utils import normalize_url


def parse_book(html: str, url: str) -> dict[str, object]:
    soup = BeautifulSoup(html, "html.parser")
    title = soup.select_one(".product_main h1")
    price = soup.select_one(".product_main .price_color")
    availability = soup.select_one(".product_main .availability")
    if title is None or price is None or availability is None:
        raise ValueError("Page is missing book title, price or availability")
    price_match = re.search(r"\d+\.\d{2}", price.get_text())
    stock_match = re.search(r"\((\d+) available\)", availability.get_text())
    if price_match is None:
        raise ValueError("Invalid book price")
    if stock_match is not None:
        stock = int(stock_match.group(1))
    elif "out of stock" in availability.get_text().lower():
        stock = 0
    else:
        raise ValueError("Invalid book availability")
    return {
        "url": url,
        "title": title.get_text(" ", strip=True),
        "price_gbp": float(price_match.group()),
        "stock": stock,
    }


def parse(html: str, page_url: str) -> tuple[str, str, list[str]]:
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.get_text(" ", strip=True)[:300] if soup.title else ""
    for tag in soup(["script", "style"]):
        tag.decompose()
    content = soup.get_text(" ", strip=True)[:8000]
    links: list[str] = []
    seen: set[str] = set()
    for tag in soup.find_all("a", href=True):
        url = normalize_url(tag["href"], page_url)
        if url is None or url == page_url or url in seen:
            continue
        seen.add(url)
        links.append(url)
    return title, content, links

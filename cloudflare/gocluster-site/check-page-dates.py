"""Check the date metadata in the static GoCluster site before release."""

import argparse
from datetime import date, datetime, timezone
from html.parser import HTMLParser
import json
from pathlib import Path
import re
import sys
from xml.etree import ElementTree


ORIGIN = "https://www.n2wq.com"
SITEMAP_NS = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)
CALENDAR_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
ARTICLE_TYPES = {"Article", "TechArticle", "BlogPosting", "NewsArticle"}
PAGE_TYPES = ARTICLE_TYPES | {"WebPage", "ProfilePage", "WebApplication"}
MONTHS = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)


class PageMetadata(HTMLParser):
    def __init__(self):
        super().__init__()
        self.canonicals = []
        self.times = []
        self.og_types = []
        self.og_modified = []
        self.json_ld = []
        self.script = None
        self.time_text = None
        self.time_value = None

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag == "link" and attributes.get("rel") == "canonical":
            self.canonicals.append(attributes.get("href"))
        elif tag == "meta":
            if attributes.get("property") == "og:type":
                self.og_types.append(attributes.get("content"))
            elif attributes.get("property") == "article:modified_time":
                self.og_modified.append(attributes.get("content"))
        elif tag == "script" and attributes.get("type") == "application/ld+json":
            self.script = []
        elif tag == "time":
            self.time_text = []
            self.time_value = attributes.get("datetime")

    def handle_data(self, data):
        if self.script is not None:
            self.script.append(data)
        if self.time_text is not None:
            self.time_text.append(data)

    def handle_endtag(self, tag):
        if tag == "script" and self.script is not None:
            self.json_ld.append("".join(self.script))
            self.script = None
        elif tag == "time" and self.time_text is not None:
            self.times.append((self.time_value, " ".join("".join(self.time_text).split())))
            self.time_text = None


def single(values, field):
    if len(values) != 1:
        raise ValueError(f"{field}: expected one value, found {len(values)}")
    return values[0]


def check_timestamp(value, field, now):
    if not isinstance(value, str) or not TIMESTAMP.fullmatch(value):
        raise ValueError(f"{field}: expected a timestamp with a time zone, found {value!r}")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"{field}: invalid timestamp {value!r}") from error
    if parsed > now:
        raise ValueError(f"{field}: timestamp is in the future: {value!r}")
    return parsed


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"JSON-LD: duplicate key {key!r}")
        result[key] = value
    return result


def graph_nodes(data):
    if isinstance(data, list):
        for item in data:
            yield from graph_nodes(item)
    elif isinstance(data, dict):
        yield data
        if "@graph" in data:
            yield from graph_nodes(data["@graph"])
    else:
        raise ValueError("JSON-LD: expected an object or a list of objects")


def check_structured_dates(page, canonical, modified, now):
    page_nodes = 0
    for block in page.json_ld:
        for node in graph_nodes(json.loads(block, object_pairs_hook=unique_object)):
            types = node.get("@type", [])
            if isinstance(types, str):
                types = [types]
            if not isinstance(types, list) or any(not isinstance(kind, str) for kind in types):
                raise ValueError("JSON-LD: invalid @type")
            label = ", ".join(types) or "node"
            page_type = bool(PAGE_TYPES.intersection(types))
            if "FAQPage" in types:
                # The command guides include FAQ markup for a section of the article.
                page_type |= node.get("url") == canonical or canonical == ORIGIN + "/faq/"
            is_page = page_type and node.get("url", canonical) == canonical
            if is_page:
                page_nodes += 1
            if is_page or "dateModified" in node:
                value = node.get("dateModified")
                check_timestamp(value, f"{label}.dateModified", now)
                if value != modified:
                    raise ValueError(f"{label}.dateModified: {value!r} differs from sitemap {modified!r}")
            if "datePublished" in node:
                value = node["datePublished"]
                if (
                    "SoftwareApplication" in types
                    and isinstance(value, str)
                    and CALENDAR_DATE.fullmatch(value)
                ):
                    try:
                        published = date.fromisoformat(value)
                    except ValueError as error:
                        raise ValueError(f"{label}.datePublished: invalid date {value!r}") from error
                    if published > now.date():
                        raise ValueError(f"{label}.datePublished: date is in the future: {value!r}")
                else:
                    check_timestamp(value, f"{label}.datePublished", now)
            if "dateCreated" in node and "ProfilePage" in types:
                check_timestamp(node["dateCreated"], f"{label}.dateCreated", now)
    if not page_nodes:
        raise ValueError("JSON-LD: missing structured data for the page")


def read_sitemap(path):
    root = ElementTree.parse(path).getroot()
    if root.tag != SITEMAP_NS + "urlset":
        raise ValueError("expected a sitemap urlset")
    dates = {}
    for entry in root.findall(SITEMAP_NS + "url"):
        loc = single(entry.findall(SITEMAP_NS + "loc"), "loc").text
        if not loc:
            raise ValueError("empty sitemap URL")
        if loc in dates:
            raise ValueError(f"duplicate URL {loc}")
        dates[loc] = single(entry.findall(SITEMAP_NS + "lastmod"), f"{loc} lastmod").text
    if not dates:
        raise ValueError("no sitemap URLs")
    return dates


def check_page(path, canonical, modified, now):
    stamped = check_timestamp(modified, "sitemap lastmod", now)
    page = PageMetadata()
    page.feed(path.read_text(encoding="utf-8"))
    page.close()
    if single(page.canonicals, "canonical link") != canonical:
        raise ValueError(f"canonical link: expected {canonical}")
    html_timestamp, visible_date = single(page.times, "Last updated time")
    if html_timestamp != modified:
        raise ValueError(f"time datetime: {html_timestamp!r} differs from sitemap {modified!r}")
    expected_date = f"{stamped.day} {MONTHS[stamped.month - 1]} {stamped.year}"
    if visible_date != expected_date:
        raise ValueError(f"visible date: expected {expected_date!r}, found {visible_date!r}")
    if "article" in page.og_types or page.og_modified:
        og_modified = single(page.og_modified, "Open Graph article:modified_time")
        if og_modified != modified:
            raise ValueError(f"Open Graph article:modified_time: {og_modified!r} differs from sitemap {modified!r}")
    check_structured_dates(page, canonical, modified, now)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("site", type=Path, default=Path(__file__).with_name("site"), nargs="?")
    site = parser.parse_args().site
    try:
        sitemap = read_sitemap(site / "sitemap.xml")
    except (OSError, ElementTree.ParseError, ValueError) as error:
        print(f"sitemap.xml: {error}", file=sys.stderr)
        return 1

    errors = []
    pages = set()
    now = datetime.now(timezone.utc)
    for path in sorted(site.rglob("*.html")):
        relative = path.relative_to(site)
        if relative.name != "index.html":
            errors.append(f"{relative}: expected an index.html page")
            continue
        canonical = ORIGIN + "/" + "".join(f"{part}/" for part in relative.parts[:-1])
        pages.add(canonical)
        if canonical not in sitemap:
            errors.append(f"{relative}: missing from sitemap: {canonical}")
            continue
        try:
            check_page(path, canonical, sitemap[canonical], now)
        except (OSError, ValueError) as error:
            errors.append(f"{relative}: {error}")

    errors.extend(f"sitemap.xml: no HTML page for {url}" for url in sorted(sitemap.keys() - pages))
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"Verified date metadata for {len(pages)} sitemap pages.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Defer scheduled collector writes until external news requests are complete."""
from collections import Counter
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select, update

from app import (
    Article, ArticleMatch, Category, NEWS_CATEGORY_NAMES, SessionLocal,
    _dedupe_title_key, _host_from_url, article_hash, exact_phrase_match,
)


def _chunks(values, size=400):
    values = list(values)
    for i in range(0, len(values), size):
        yield values[i:i + size]


class CollectorBuffer:
    """Buffer matched items and persist them in one short DB transaction.

    Only article titles are downloaded for the recent-title dedupe index.
    Existing candidate metadata uses lengths instead of article/summary bodies.
    Groups preserve the existing per-source new-article statistics.
    """

    def __init__(self):
        self.items = []

    def writer(self, group):
        def enqueue(**data):
            if data.get("link"):
                self.items.append((group, data))
            # Actual ids and insertion counts are determined at flush time.
            return None, False, False
        return enqueue

    def flush(self):
        counts = Counter()
        if not self.items:
            return counts

        hashes = {article_hash(item["link"]) for _, item in self.items}
        title_keys = {_dedupe_title_key(item["title"])
                      for _, item in self.items if item.get("title")}
        now = datetime.now(timezone.utc)
        with SessionLocal() as session:
            categories = dict(session.execute(select(Category.name, Category.id)).all())
            recent = session.execute(
                select(Article.id, Article.title)
                .where(Article.detected_at >= now - timedelta(days=7))
                .order_by(Article.detected_at.desc())
                .limit(1200)
            )
            # Match in the same newest-first order as the old upsert.
            title_ids = {}
            for article_id, title in recent:
                key = _dedupe_title_key(title)
                if key in title_keys:
                    title_ids.setdefault(key, article_id)

            metadata = select(
                Article.id, Article.url_hash, Article.title, Article.link,
                Article.source, Article.published_at,
                func.length(Article.description),
            )
            by_id = {}
            by_hash = {}

            def remember(row):
                article_id, url_hash, title, link, source, published, description_len = row
                if article_id in by_id:
                    return
                record = dict(id=article_id, url_hash=url_hash, title=title,
                              link=link, source=source, published_at=published,
                              description_len=description_len or 0,
                              updates={}, tags=set(), pending_tags=[])
                by_id[article_id] = record
                by_hash[url_hash] = record

            for batch in _chunks(hashes):
                for row in session.execute(metadata.where(Article.url_hash.in_(batch))):
                    remember(row)
            for batch in _chunks(set(title_ids.values()) - set(by_id)):
                for row in session.execute(metadata.where(Article.id.in_(batch))):
                    remember(row)
            for batch in _chunks(by_id):
                for article_id, category_id, keyword in session.execute(
                    select(ArticleMatch.article_id, ArticleMatch.category_id, ArticleMatch.keyword)
                    .where(ArticleMatch.article_id.in_(batch))
                ):
                    by_id[article_id]["tags"].add((category_id, keyword))

            by_title = {key: by_id[article_id] for key, article_id in title_ids.items()
                        if article_id in by_id}
            new_records = []

            for group, data in self.items:
                category_name = data["category_name"]
                category_id = categories.get(category_name)
                if category_id is None:
                    continue
                url_hash = article_hash(data["link"])
                title = data.get("title") or "(제목 없음)"
                key = _dedupe_title_key(title)
                record = by_hash.get(url_hash)
                if record is None and data.get("title"):
                    record = by_title.get(key)

                # Match the title that is actually stored/displayed, including
                # when URL/title dedupe joins a candidate to an existing article.
                stored_title = record["title"] if record is not None else title
                keywords = [
                    kw for kw in data["matched_keywords"]
                    if category_name not in NEWS_CATEGORY_NAMES
                    or exact_phrase_match(kw, stored_title)
                ]
                if not keywords:
                    continue

                description = data.get("description") or ""
                if record is None:
                    record = dict(
                        id=None, url_hash=url_hash, title=title,
                        link=data["link"], source=data.get("source") or "Unknown",
                        published_at=data.get("published_at"), description_len=len(description),
                        updates={"description": description}, tags=set(), pending_tags=[],
                    )
                    new_records.append(record)
                    by_hash[url_hash] = record
                    if data.get("title"):
                        by_title[key] = record
                    counts[group] += 1
                else:
                    changes = record["updates"]
                    if record["published_at"] is None and data.get("published_at"):
                        record["published_at"] = changes["published_at"] = data["published_at"]
                    if len(description) > record["description_len"]:
                        record["description_len"] = len(description)
                        changes["description"] = description
                    if data.get("source") and record["source"] in ("", None, "Unknown"):
                        record["source"] = changes["source"] = data["source"]
                    old_host = _host_from_url(record["link"])
                    new_host = _host_from_url(data["link"])
                    if old_host == "news.google.com" and new_host and new_host != "news.google.com":
                        conflicting = by_hash.get(url_hash)
                        if conflicting is None or conflicting is record:
                            by_hash.pop(record["url_hash"], None)
                            record["link"] = changes["link"] = data["link"]
                            record["url_hash"] = changes["url_hash"] = url_hash
                            by_hash[url_hash] = record

                for keyword in keywords:
                    tag = (category_id, keyword)
                    if tag not in record["tags"]:
                        record["tags"].add(tag)
                        record["pending_tags"].append(tag)

            # Only update rows whose metadata actually improved. Do not read,
            # overwrite, or download existing article summaries.
            for record in by_id.values():
                if record["updates"]:
                    session.execute(
                        update(Article).where(Article.id == record["id"])
                        .values(**record["updates"])
                        .execution_options(synchronize_session=False)
                    )

            inserted = [
                Article(url_hash=r["url_hash"], title=r["title"], link=r["link"],
                        source=r["source"], published_at=r["published_at"],
                        detected_at=now, description=r["updates"]["description"], summary=None)
                for r in new_records
            ]
            session.add_all(inserted)
            session.flush()
            for record, article in zip(new_records, inserted):
                record["id"] = article.id

            session.add_all([
                ArticleMatch(article_id=record["id"], category_id=category_id, keyword=keyword)
                for record in [*by_id.values(), *new_records]
                for category_id, keyword in record["pending_tags"]
            ])
            session.commit()

        self.items.clear()
        return counts

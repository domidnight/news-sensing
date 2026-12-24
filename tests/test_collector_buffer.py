"""Offline regression tests for the quota-conscious scheduled collector."""
import os
import tempfile
import unittest
from datetime import datetime, timezone, timedelta
from unittest.mock import patch

# Never let these tests touch a configured production DB.
os.environ["DATABASE_URL"] = "sqlite://"
import app
import collector_buffer
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker


class CollectorBufferTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = create_engine("sqlite:///" + self.tmp.name + "/test.db")
        self.sessions = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.patches = [
            patch.object(app, "engine", self.engine),
            patch.object(app, "SessionLocal", self.sessions),
            patch.object(collector_buffer, "SessionLocal", self.sessions),
        ]
        for p in self.patches:
            p.start()
        app.init_db()

    def tearDown(self):
        self.engine.dispose()
        for p in reversed(self.patches):
            p.stop()
        self.tmp.cleanup()

    def item(self, **kwargs):
        return dict(category_name="AI", title="AI data centers and exports",
                    link="https://news.google.com/articles/test",
                    source="Unknown", published_at=None,
                    description="short", matched_keywords=['"AI" AND "Data Center"']) | kwargs

    def test_merge_preserve_summary_and_add_tags(self):
        existing_id, _, _ = app.upsert_article(**self.item())
        app.update_article_summary(existing_id, "Existing summary")
        with self.sessions() as session:
            old_detected = session.get(app.Article, existing_id).detected_at
        buffer = collector_buffer.CollectorBuffer()
        direct = buffer.writer("direct")
        google = buffer.writer("google")
        direct(**self.item(link="https://reuters.com/story", source="Reuters",
                           description="longer description",
                           matched_keywords=['"AI" AND "Exports"']))
        google(**self.item(link="https://reuters.com/story", source="Reuters",
                           matched_keywords=['"AI" AND "Data Center"','"AI" AND "Nvidia"']))
        self.assertEqual(sum(buffer.flush().values()), 0)
        with self.sessions() as session:
            articles = session.scalars(select(app.Article)).all()
            self.assertEqual(len(articles), 1)
            a = articles[0]
            self.assertEqual(a.id, existing_id)
            self.assertEqual(a.link, "https://reuters.com/story")
            self.assertEqual(a.description, "longer description")
            self.assertEqual(a.summary, "Existing summary")
            self.assertEqual(a.detected_at, old_detected)
            tags = set(session.scalars(select(app.ArticleMatch.keyword)))
            self.assertEqual(tags, {'"AI" AND "Data Center"', '"AI" AND "Exports"'})

    def test_new_group_counts_idempotence_and_social(self):
        buffer = collector_buffer.CollectorBuffer()
        direct = buffer.writer("direct")
        google = buffer.writer("google")
        social = buffer.writer("social")
        def enqueue():
            direct(**self.item(link="https://reuters.com/story", source="Reuters"))
            google(**self.item(link="https://news.google.com/articles/other",
                               matched_keywords=['"AI" AND "Exports"']))
            google(**self.item(title="Commerce secretary faces Nvidia probe",
                               link="https://reuters.com/not-a-match"))
            social(**self.item(category_name="소셜 (Rubio)", title="A post",
                               link="https://x.com/SecRubio/status/1",
                               source="X · @SecRubio", matched_keywords=["@SecRubio"]))
        enqueue()
        self.assertEqual(dict(buffer.flush()), {"direct": 1, "social": 1})
        enqueue()
        self.assertEqual(sum(buffer.flush().values()), 0)
        with self.sessions() as session:
            self.assertEqual(len(session.scalars(select(app.Article)).all()), 2)
            self.assertEqual(set(session.scalars(select(app.ArticleMatch.keyword))),
                             {'"AI" AND "Data Center"', '"AI" AND "Exports"', "@SecRubio"})

    def test_maintenance_migration_only_once_and_retention(self):
        aid, _, _ = app.upsert_article(**self.item())
        old_id, _, _ = app.upsert_article(**self.item(title="AI exports",
                                 link="https://reuters.com/old",
                                 matched_keywords=['AI']))
        with self.sessions() as session:
            cid = session.scalar(select(app.Category.id).where(app.Category.name == "AI"))
            session.add(app.ArticleMatch(article_id=aid, category_id=cid, keyword='"Nvidia"'))
            session.get(app.Article, old_id).detected_at = datetime.now(timezone.utc) - timedelta(days=60)
            session.commit()
        self.assertEqual(app.prepare_collector(), (1, 1))
        with patch.object(app, "purge_old_articles", side_effect=AssertionError("repeated")), \
             patch.object(app, "purge_non_title_article_matches", side_effect=AssertionError("repeated")), \
             patch.object(app, "init_db", side_effect=AssertionError("repeated")):
            self.assertEqual(app.prepare_collector(), (0, 0))
        with self.sessions() as session:
            self.assertEqual(len(session.scalars(select(app.Article)).all()), 1)
            self.assertEqual(set(session.scalars(select(app.ArticleMatch.keyword))),
                             {'"AI" AND "Data Center"'})

    def test_no_body_or_summary_download_for_dedupe(self):
        # An existing article has a large body and summary, neither should be
        # transferred for repetitive candidate checks.
        aid, _, _ = app.upsert_article(**self.item(description="x" * 100_000))
        app.update_article_summary(aid, "y" * 10_000)
        queries = []
        @event.listens_for(self.engine, "before_cursor_execute")
        def log(conn, cursor, statement, parameters, context, executemany):
            queries.append(statement)
        buffer = collector_buffer.CollectorBuffer()
        for i in range(50):
            buffer.writer("google")(**self.item(link=f"https://reuters.com/redirect/{i}"))
        self.assertEqual(sum(buffer.flush().values()), 0)
        selects = [q.lower() for q in queries if q.lstrip().lower().startswith("select")]
        self.assertEqual(sum("select articles.id, articles.title" in q for q in selects), 1)
        self.assertFalse(any("articles.summary" in q for q in selects))
        self.assertTrue(all("articles.description" not in q or
                            "length(articles.description)" in q for q in selects))
        self.assertLessEqual(len(selects), 5)


if __name__ == "__main__":
    unittest.main()

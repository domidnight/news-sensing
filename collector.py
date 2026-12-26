"""
Cloudflare Cron이 GitHub Actions를 통해 실행하는 V3 Hybrid 뉴스 + 공개 소셜 수집기입니다.
"""

import os

from sqlalchemy.exc import OperationalError

from app import (
    ARTICLE_RETENTION_DAYS,
    AUTO_SUMMARY_DAILY_LIMIT,
    AUTO_SUMMARY_PER_RUN_LIMIT,
    collect_all_categories,
    collect_social_posts,
    get_summary_quota_status,
    engine,
    get_settings,
    prepare_collector,
    summarize_pending_articles,
)
from collector_buffer import CollectorBuffer


def main():
    try:
        purged_old_articles, purged_non_title_matches = prepare_collector()
        settings = get_settings()
    finally:
        # The actual network scraping may take minutes. Release all DB
        # connections before it starts so Neon can scale down when idle.
        engine.dispose()

    buffer = CollectorBuffer()

    # Hybrid news collection:
    # 직접 센싱 + Google News RSS 보조망
    news_stats = collect_all_categories(
        generate_summaries=False,
        deferred=buffer,
        settings=settings,
    )
    social_stats = collect_social_posts(deferred=buffer)

    staged_count = len(buffer.items)
    counts = buffer.flush()
    for group in ("state", "direct", "native"):
        news_stats[group]["new_articles"] = counts[group]
    news_stats["google_new_articles"] = counts["google"]
    news_stats["new_articles"] = sum(counts[group] for group in ("state", "direct", "native", "google"))
    social_stats["new_posts"] = counts["social"]
    print(f"Buffered articles: {staged_count}; saved once; new: {sum(counts.values())}")

    # Gemini free-tier의 분당 요청 제한을 피하고 수동 요약 여유를 보호하기 위해
    # 한 번의 30분 collector 실행에서는 자동 요약을 최대 2건만 요청합니다.
    auto_summary = summarize_pending_articles(
        limit=min(
            AUTO_SUMMARY_PER_RUN_LIMIT,
            AUTO_SUMMARY_DAILY_LIMIT,
        )
    )
    quota = get_summary_quota_status()
    engine.dispose()

    direct = news_stats.get("direct", {})
    native = news_stats.get("native", {})

    print(
        "=== GPA V3.2 KEYWORD-FIRST HYBRID COLLECTOR COMPLETE ==="
    )
    print(
        f"Article retention days : {ARTICLE_RETENTION_DAYS}"
    )
    print(
        f"Old articles purged    : {purged_old_articles}"
    )
    print(
        f"Non-title tags purged  : {purged_non_title_matches}"
    )
    print(
        f"Direct sources enabled : "
        f"{direct.get('sources_enabled', 0)}"
    )
    print(
        f"Direct sources checked : "
        f"{direct.get('sources_checked', 0)}"
    )
    print(
        f"Direct candidate URLs   : "
        f"{direct.get('candidate_urls', 0)}"
    )
    print(
        f"Direct pages checked    : "
        f"{direct.get('pages_checked', 0)}"
    )
    print(
        f"Direct matched articles : "
        f"{direct.get('matched_articles', 0)}"
    )
    print(
        f"Direct new articles     : "
        f"{direct.get('new_articles', 0)}"
    )
    print(
        f"Direct page failures    : "
        f"{direct.get('page_failures', 0)}"
    )
    print(
        f"Direct source failures  : "
        f"{direct.get('source_failures', 0)}"
    )
    print(
        f"Native search pages     : "
        f"{native.get('search_pages_checked', 0)}"
    )
    print(
        f"Native search failures  : "
        f"{native.get('search_page_failures', 0)}"
    )
    print(
        f"Native candidate URLs   : "
        f"{native.get('candidate_urls', 0)}"
    )
    print(
        f"Native page failures    : "
        f"{native.get('article_page_failures', 0)}"
    )
    print(
        f"Native fallback saved   : "
        f"{native.get('fallback_saved', 0)}"
    )
    print(
        f"Native new articles     : "
        f"{native.get('new_articles', 0)}"
    )
    print(
        f"Google feeds checked    : "
        f"{news_stats['feeds_checked']}"
    )
    print(
        f"Google matched articles : "
        f"{news_stats['matched_articles']}"
    )
    print(
        f"Google new articles     : "
        f"{news_stats.get('google_new_articles', 0)}"
    )
    print(
        f"Total new articles      : "
        f"{news_stats['new_articles']}"
    )
    print(
        f"Social profiles         : "
        f"{social_stats['profiles_checked']}"
    )
    print(
        f"Social posts seen       : "
        f"{social_stats['matched_posts']}"
    )
    print(
        f"New social posts        : "
        f"{social_stats['new_posts']}"
    )
    print(
        f"Auto summaries/run cap  : {AUTO_SUMMARY_PER_RUN_LIMIT}"
    )
    print(
        f"Auto summaries          : "
        f"{auto_summary['summarized']}"
    )
    print(
        f"Auto summary failed     : "
        f"{auto_summary['failed']}"
    )
    print(
        f"Auto requests today     : "
        f"{quota['auto_used']}/{quota['auto_limit']}"
    )
    print(
        f"Manual requests today   : "
        f"{quota['manual_used']}/{quota['manual_limit']}"
    )
    print(
        f"Gemini requests today   : "
        f"{quota['total_used']}/{quota['total_limit']}"
    )
    print(
        "External quota hit      : "
        f"{auto_summary.get('external_quota_exhausted', False)}"
    )
    print(
        "Google RSS errors       : "
        f"{news_stats['errors']}"
    )
    print(
        "Social errors           : "
        f"{social_stats['errors']}"
    )


def run():
    """Retry on the next scheduled run when Neon has explicitly blocked its quota."""
    try:
        main()
    except OperationalError as exc:
        # Only the exact provider quota error is expected. Authentication,
        # networking, permissions and other database errors must still fail
        # the workflow and generate the normal GitHub failure notification.
        message = str(exc.orig).casefold()
        if "your account or project has exceeded the quota" not in message:
            raise

        notice = (
            "Neon DB quota exceeded. Collection could not finish; "
            "the next scheduled run will retry automatically."
        )
        print(f"::warning title=Neon DB quota exceeded::{notice}")
        summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary_path:
            try:
                with open(summary_path, "a", encoding="utf-8") as summary:
                    summary.write("## Collection deferred — Neon DB quota reached\n\n")
                    summary.write(notice + "\n")
            except OSError:
                print("Could not write workflow summary.")
        # A known temporary quota restriction is not an unexpected failure.
        # The warning/summary explicitly distinguishes this from collected data.
    finally:
        engine.dispose()


if __name__ == "__main__":
    run()

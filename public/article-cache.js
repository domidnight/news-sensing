// Small device-local read-only backup. No credentials, settings, or quota data.
const STORAGE_KEY = "gpa_article_cache_v1";
const MAX_AGE = 7 * 24 * 60 * 60 * 1000;
const MAX_ENTRIES = 24;
const MAX_CHARS = 2_000_000;
const FIELDS = [
  "id", "title", "link", "source", "published_at", "detected_at",
  "description", "summary", "tags",
];

export class ArticleCache {
  constructor(storage = null, now = () => Date.now()) {
    this.storage = storage;
    this.now = now;
    this.entries = {};
    try {
      const data = JSON.parse(storage?.getItem(STORAGE_KEY) || "{}");
      if (data && typeof data === "object" && !Array.isArray(data)) this.entries = data;
    } catch {}
    this.persist();
  }
  prune() {
    const cutoff = this.now() - MAX_AGE;
    this.entries = Object.fromEntries(Object.entries(this.entries)
      .filter(([key, value]) => key.startsWith("/api/articles?") &&
        Array.isArray(value?.articles) && Number.isFinite(value.savedAt) &&
        value.savedAt >= cutoff && value.savedAt <= this.now())
      .sort((a, b) => b[1].savedAt - a[1].savedAt)
      .slice(0, MAX_ENTRIES));
  }
  persist() {
    this.prune();
    let data = JSON.stringify(this.entries);
    while (data.length > MAX_CHARS && Object.keys(this.entries).length) {
      delete this.entries[Object.keys(this.entries).at(-1)];
      data = JSON.stringify(this.entries);
    }
    try { this.storage?.setItem(STORAGE_KEY, data); } catch {}
  }
  get(key, maxAge = MAX_AGE) {
    this.prune();
    const item = this.entries[key];
    return item && this.now() - item.savedAt <= maxAge ? item : null;
  }
  hasAny() {
    this.prune();
    return Object.keys(this.entries).length > 0;
  }
  put(key, articles) {
    if (!key.startsWith("/api/articles?") || !Array.isArray(articles)) return;
    this.entries[key] = {
      savedAt: this.now(),
      articles: articles.map(a => Object.fromEntries(
        FIELDS.filter(f => Object.hasOwn(a, f)).map(f => [f, a[f]])
      )),
    };
    this.persist();
  }
  updateSummary(id, summary) {
    if (!summary) return;
    for (const item of Object.values(this.entries)) {
      for (const article of item.articles) {
        if (String(article.id) === String(id)) article.summary = summary;
      }
    }
    this.persist();
  }
  clear() {
    this.entries = {};
    try { this.storage?.removeItem(STORAGE_KEY); } catch {}
  }
}

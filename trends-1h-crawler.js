/**
 * WatchTop10 — 1-Hour Google Trends Classic (YouTube + Web) Crawler
 *
 * Queries Google Trends Classic Explore (`time=now 1-H`, Worldwide, `gprop=youtube` + `gprop=''`),
 * extracts Rising & Breakout queries/topics, correlates Web + YouTube overlap,
 * and ships signals to `/wp-json/tc/v1/trends-ingest` for dynamic category & keyword promotion.
 */

const SITE_URL   = (process.env.WATCHTOP10_URL || 'https://watchtop10.com').replace(/\/$/, '');
const API_KEY    = process.env.TC_API_KEY || '';
const SHARD_ID   = parseInt(process.env.SHARD_ID || '1', 10);
const RUNNER_KEY = process.env.RUNNER_KEY || `gh-1h-shard-${SHARD_ID}`;
const TIME_WIN   = process.env.TIME_WINDOW || 'now 1-H';
const GEO        = process.env.GEO || ''; // '' = Worldwide

const UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

const FALLBACK_PROBES = [
    { term: 'trailer',   cat: 'official-trailers-cinema',      hub: 'movies_tv_anime' },
    { term: 'movie',     cat: 'movie-recaps-explained',        hub: 'movies_tv_anime' },
    { term: 'kdrama',    cat: 'tv-series-k-drama',             hub: 'movies_tv_anime' },
    { term: 'anime',     cat: 'anime-manga',                   hub: 'movies_tv_anime' },
    { term: 'podcast',   cat: 'video-podcasts-interviews',     hub: 'creators_comedy' },
    { term: 'asmr',      cat: 'asmr-sleep-relaxation',         hub: 'music_audio' },
    { term: 'gta 6',     cat: 'aaa-open-world-games',          hub: 'gaming_esports' },
    { term: 'ai tools',  cat: 'ai-tools-models-robotics',      hub: 'tech_ai_coding' },
    { term: 'workout',   cat: 'workouts-gym-fitness',          hub: 'lifestyle_health' },
    { term: 'recipe',    cat: 'recipes-cooking-baking',        hub: 'lifestyle_health' },
    { term: 'news',      cat: 'world-news-live-coverage',      hub: 'knowledge_docs' },
    { term: 'cricket',   cat: 'cricket',                       hub: 'sports_motor' },
    { term: 'formula 1', cat: 'formula-1-motorsport',          hub: 'sports_motor' },
    { term: 'python',    cat: 'coding-software-engineering',   hub: 'tech_ai_coding' },
];

const CLASSIC_CATEGORIES = [
    { id: 0,   slug: 'general',                     name: 'Trending Now',               hub: 'trending_subjects' },
    { id: 3,   slug: 'movies-tv-animation',         name: 'Arts & Entertainment',       hub: 'movies_tv_anime' },
    { id: 8,   slug: 'aaa-open-world-games',        name: 'Gaming & Esports',           hub: 'gaming_esports' },
    { id: 16,  slug: 'world-news-live-coverage',    name: 'World News & Live Coverage', hub: 'knowledge_docs' },
    { id: 5,   slug: 'ai-tools-models-robotics',    name: 'Tech, AI & Gadgets',         hub: 'tech_ai_coding' },
    { id: 7,   slug: 'personal-finance-investing',  name: 'Finance & Trading',          hub: 'business_finance' },
    { id: 71,  slug: 'recipes-cooking-baking',      name: 'Food & Cooking',             hub: 'lifestyle_health' },
    { id: 44,  slug: 'workouts-gym-fitness',        name: 'Fitness & Beauty',           hub: 'lifestyle_health' },
    { id: 22,  slug: 'video-essays-books-stories',  name: 'Books, Stories & Devotional',hub: 'knowledge_docs' },
];

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function slugify(str) {
    return String(str || '')
        .toLowerCase()
        .replace(/[^a-z0-9]+/g, '-')
        .replace(/^-+|-+$/g, '')
        .slice(0, 64) || 'general';
}

function stripXssi(text) {
    return String(text || '').replace(/^\)\]\}',?\n/, '');
}

async function initCookieJar() {
    const res = await fetch('https://trends.google.com/trends/explore?geo=&hl=en-US', {
        headers: { 'User-Agent': UA, 'Accept-Language': 'en-US,en;q=0.9' },
    });
    const setCookies = res.headers.getSetCookie ? res.headers.getSetCookie() : [];
    return setCookies.map((c) => c.split(';')[0]).join('; ');
}

async function fetchTrendsExplore(cookie, { keyword = '', cat = 0, gprop = 'youtube' }) {
    const reqObj = {
        comparisonItem: [{ keyword, geo: GEO, time: TIME_WIN }],
        category: cat,
        property: gprop,
    };
    const url = `https://trends.google.com/trends/api/explore?hl=en-US&tz=0&req=${encodeURIComponent(JSON.stringify(reqObj))}`;
    const res = await fetch(url, {
        headers: {
            'User-Agent': UA,
            'Cookie': cookie,
            'Referer': 'https://trends.google.com/trends/explore',
            'Accept': 'application/json, text/plain, */*',
        },
    });
    if (res.status === 429) return { status: 429, widgets: [] };
    if (!res.ok) return { status: res.status, widgets: [] };
    const data = JSON.parse(stripXssi(await res.text()));
    return { status: 200, widgets: data.widgets || [] };
}

async function fetchRelatedQueries(cookie, widget) {
    if (!widget || !widget.token || !widget.request) return [];
    const url = `https://trends.google.com/trends/api/widgetdata/relatedsearches?hl=en-US&tz=0&req=${encodeURIComponent(JSON.stringify(widget.request))}&token=${encodeURIComponent(widget.token)}`;
    const res = await fetch(url, {
        headers: {
            'User-Agent': UA,
            'Cookie': cookie,
            'Referer': 'https://trends.google.com/trends/explore',
            'Accept': 'application/json, text/plain, */*',
        },
    });
    if (!res.ok) return [];
    const data = JSON.parse(stripXssi(await res.text()));
    const ranked = data?.default?.rankedList || [];
    // rankedList[0] = Top, rankedList[1] = Rising
    const rising = ranked[1]?.rankedKeyword || [];
    const top    = ranked[0]?.rankedKeyword || [];
    return rising.map((item) => {
        const val = Number(item.value || 0);
        const fval = String(item.formattedValue || '');
        const isBreakout = /breakout/i.test(fval) || val >= 5000;
        const momentum = isBreakout ? 92 : Math.max(40, Math.min(89, Math.round(40 + Math.log10(Math.max(10, val)) * 14)));
        return {
            query: item.query || '',
            growth_pct: isBreakout ? 5000 : val,
            is_breakout: isBreakout,
            momentum_score: momentum,
            related_top: top.slice(0, 5).map((t) => t.query).filter(Boolean),
        };
    }).filter((x) => x.query);
}

async function loadRemoteProbes() {
    try {
        const res = await fetch(`${SITE_URL}/wp-json/trendclip/v1/trends-config?key=${encodeURIComponent(API_KEY)}`);
        if (!res.ok) return FALLBACK_PROBES;
        const cfg = await res.json();
        const probes = (cfg.probe_terms_1h || []).filter((p) => p.enabled !== false && p.term);
        if (!probes.length) return FALLBACK_PROBES;
        return probes.map((p) => ({
            term: p.term,
            cat: slugify(p.cat || p.term),
            hub: 'trending_subjects',
        }));
    } catch {
        return FALLBACK_PROBES;
    }
}

async function main() {
    const started = Date.now();
    console.log(`[1H Classic Crawler] Starting Worldwide (${TIME_WIN}) shard=${SHARD_ID}...`);

    const probes = await loadRemoteProbes();
    const cookie = await initCookieJar();

    let exploreOk = 0;
    let explore429 = 0;
    let exploreEmpty = 0;
    const rawSignals = new Map(); // normKey -> signal

    const tasks = [];
    for (const p of probes) {
        tasks.push({ keyword: p.term, cat: 0, niche_slug: p.cat, category_name: p.term, hub: p.hub, gprop: 'youtube' });
        tasks.push({ keyword: p.term, cat: 0, niche_slug: p.cat, category_name: p.term, hub: p.hub, gprop: '' });
    }
    for (const c of CLASSIC_CATEGORIES) {
        tasks.push({ keyword: '', cat: c.id, niche_slug: c.slug, category_name: c.name, hub: c.hub, gprop: 'youtube' });
    }

    for (const t of tasks) {
        const exp = await fetchTrendsExplore(cookie, { keyword: t.keyword, cat: t.cat, gprop: t.gprop });
        if (exp.status === 429) {
            explore429++;
            await sleep(2500);
            continue;
        }
        if (exp.status !== 200) {
            exploreEmpty++;
            await sleep(800);
            continue;
        }
        exploreOk++;

        const relWidget = exp.widgets.find((w) => w.id === 'RELATED_QUERIES');
        const rows = await fetchRelatedQueries(cookie, relWidget);
        if (!rows.length) exploreEmpty++;

        for (const r of rows) {
            const norm = r.query.toLowerCase().trim();
            const gpropLabel = t.gprop === 'youtube' ? 'youtube' : 'web';
            const existing = rawSignals.get(norm);

            // Derive a dynamic category slug if the probe was general ('general')
            const targetSlug = (t.niche_slug && t.niche_slug !== 'general') ? t.niche_slug : slugify(r.query);
            const targetName = (t.niche_slug && t.niche_slug !== 'general') ? t.category_name : r.query;

            if (!existing) {
                rawSignals.set(norm, {
                    pipeline: 'youtube_discovery',
                    entity_kind: 'query',
                    term: r.query,
                    niche_slug: targetSlug,
                    category_name: targetName,
                    hub: t.hub,
                    gprop: gpropLabel,
                    geo: 'GLOBAL',
                    time_window: TIME_WIN,
                    momentum_score: r.momentum_score,
                    growth_pct: r.growth_pct,
                    is_breakout: r.is_breakout,
                    related: r.related_top,
                    _sources: new Set([gpropLabel]),
                });
            } else {
                existing._sources.add(gpropLabel);
                if (existing._sources.has('youtube') && existing._sources.has('web')) {
                    // Corroborated on BOTH Web & YouTube in the last 1 hour -> priority boost
                    existing.gprop = 'youtube';
                    existing.momentum_score = Math.min(100, Math.max(existing.momentum_score, r.momentum_score) + 12);
                    if (r.is_breakout) existing.is_breakout = true;
                }
            }
        }
        await sleep(750);
    }

    const signals = Array.from(rawSignals.values()).map(({ _sources, ...rest }) => rest);
    console.log(`[1H Classic Crawler] Collected ${signals.length} unique signals (ok=${exploreOk}, 429=${explore429}).`);

    const payload = {
        shard_id: SHARD_ID,
        runner_key: RUNNER_KEY,
        telemetry: {
            partition_id: SHARD_ID,
            runner_key: RUNNER_KEY,
            gprop: 'youtube,web',
            time_window: TIME_WIN,
            geos: 'GLOBAL',
            seeds_loaded: tasks.length,
            explore_ok: exploreOk,
            explore_429: explore429,
            explore_empty: exploreEmpty,
            duration_ms: Date.now() - started,
            status: explore429 > tasks.length / 2 ? 'partial' : 'ok',
        },
        signals,
    };

    const ingestRes = await fetch(`${SITE_URL}/wp-json/trendclip/v1/trends-ingest?key=${encodeURIComponent(API_KEY)}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
    });
    const ingestJson = await ingestRes.json().catch(() => ({}));
    console.log('[1H Classic Crawler] Ingest response:', JSON.stringify(ingestJson));
}

main().catch((err) => {
    console.error('[1H Classic Crawler] Fatal:', err);
    process.exit(1);
});

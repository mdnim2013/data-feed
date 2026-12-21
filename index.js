'use strict';

const fs = require('fs');
const path = require('path');

const SHARD_ID = process.env.SHARD_ID || '1';
const TEST_NICHE = process.env.TEST_NICHE || '';
const REGION_CODE = (process.env.REGION_CODE || 'US').toUpperCase();
const CRAWL_START = Date.now();
const crawlStats = {
  duration_ms: 0,
  requests_total: 0,
  http_429_count: 0,
  failed_niches: [],
  delta_vph_hits: 0,
  filtered_live_or_corrupt: 0,
};

console.log(
  TEST_NICHE
    ? `[Mesh Validator v3] Starting Single-Niche Test Crawl for "${TEST_NICHE}" (${REGION_CODE})...`
    : `[Mesh Validator v3] Starting Shard #${SHARD_ID} (${REGION_CODE})...`
);

let topicsFile = path.join(__dirname, 'node_specs.json');
if (!fs.existsSync(topicsFile)) topicsFile = path.join(__dirname, 'nodes_manifest.json');
if (!fs.existsSync(topicsFile)) topicsFile = path.join(__dirname, 'topics.json');
if (!fs.existsSync(topicsFile)) {
  console.error('FATAL: No topics manifest found.');
  process.exit(1);
}

const allTopics = JSON.parse(fs.readFileSync(topicsFile, 'utf8'));
if (!Array.isArray(allTopics)) {
  console.error('FATAL: Invalid topics configuration format.');
  process.exit(1);
}

let activeTopics;
if (TEST_NICHE) {
  activeTopics = allTopics.filter(t => t.id === TEST_NICHE);
  if (!activeTopics.length) {
    console.error(`FATAL: Test niche "${TEST_NICHE}" not found.`);
    process.exit(1);
  }
} else {
  activeTopics = allTopics.filter(t => t.enabled !== false && Array.isArray(t.keywords) && t.keywords.length > 0);
  const hasMultipleShards = activeTopics.some(t => t.shard && t.shard !== parseInt(SHARD_ID, 10));
  if (hasMultipleShards) {
    activeTopics = activeTopics.filter(t => parseInt(t.shard, 10) === parseInt(SHARD_ID, 10));
  } else if (!activeTopics.every(t => t.shard)) {
    activeTopics = activeTopics.filter((_, idx) => (idx % 6) + 1 === parseInt(SHARD_ID, 10));
  }
}

// GITHUB-SORT-2: Load stateful prev_views.json restored from prod branch
let prevViewsMap = {};
const prevViewsPath = path.join(__dirname, 'prev_views.json');
if (fs.existsSync(prevViewsPath)) {
  try {
    const parsed = JSON.parse(fs.readFileSync(prevViewsPath, 'utf8'));
    if (parsed && typeof parsed === 'object') prevViewsMap = parsed;
    console.log(`[Mesh Validator v3] Loaded ${Object.keys(prevViewsMap).length} historical view entries from prev_views.json`);
  } catch (e) {
    console.warn('[Mesh Validator v3] Warning: prev_views.json corrupt; starting fresh.');
  }
}

const totalKeywords = activeTopics.reduce((acc, t) => acc + t.keywords.length, 0);
console.log(`[Mesh Validator v3] Loaded ${activeTopics.length} niches, ${totalKeywords} keywords.`);

const CINEMA_NICHE_RE = /(trailers|cinema|bollywood|movie|kdrama|k-drama|tv-series|anime|web-series|ott)/i;
const LIVE_OR_CRICKET_SPAM_RE = /(🔴|^\s*live\s*:|\blive\s+score\b|\bind\s+vs\s+sl\b|\bmatch\s+talk\b|\bodi\s+live\b|\bcricket\s+live\b|\blive\s+stream\b|\b24\/7\b)/i;

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function parseCompactCount(str) {
  if (!str) return null;
  const cleaned = String(str).replace(/,/g, '');
  const m = cleaned.match(/([\d.]+)\s*(K|M|B|thousand|million|billion)?/i);
  if (!m) return null;
  const num = parseFloat(m[1]);
  const unit = (m[2] || '').toLowerCase();
  const mult = { k: 1e3, thousand: 1e3, m: 1e6, million: 1e6, b: 1e9, billion: 1e9 }[unit] || 1;
  return Number.isFinite(num) ? Math.round(num * mult) : null;
}

function parseDurationSec(str) {
  if (!str) return 0;
  const parts = String(str).trim().split(':').map(x => parseInt(x, 10) || 0);
  if (parts.length === 3) return parts[0] * 3600 + parts[1] * 60 + parts[2];
  if (parts.length === 2) return parts[0] * 60 + parts[1];
  if (parts.length === 1) return parts[0];
  return 0;
}

function parseAgeTextToHours(str) {
  if (!str) return null;
  const m = String(str).replace(/^Streamed\s+/i, '').match(/(\d+)\s*(second|minute|hour|day|week|month|year)/i);
  if (!m) return null;
  const val = parseInt(m[1], 10);
  const unit = m[2].toLowerCase();
  const mult = { second: 1 / 3600, minute: 1 / 60, hour: 1, day: 24, week: 168, month: 720, year: 8760 };
  return val * (mult[unit] || 0);
}

function computePulseScore(vph, ageHours, currentVph) {
  const safeVph = Math.max(0, Number(vph) || 0);
  const safeAge = Math.max(1, Number(ageHours) || 720);
  const recencyBoost = Math.exp(-safeAge / 48); // 48h smooth exponential decay
  let score = Math.log10(safeVph + 1) * 28 * (0.65 + 0.85 * recencyBoost);
  if (currentVph > safeVph && currentVph >= 50) {
    score *= 1.5;
  }
  return Number(score.toFixed(2));
}

function isCorruptViews(views, ageHours, badges) {
  const bStr = Array.isArray(badges) ? badges.join(' ').toLowerCase() : '';
  const isPremiere = bStr.includes('premiere');
  if (!isPremiere && ageHours !== null && ageHours < 24 && views > 25000000) return true;
  if (ageHours !== null && ageHours < 8760 && views > 2000000000) return true;
  return false;
}

async function fetchWithBackoff(url, opts, retries = 3) {
  for (let i = 0; i <= retries; i++) {
    crawlStats.requests_total++;
    const res = await fetch(url, opts);
    if (res.status === 429) {
      crawlStats.http_429_count++;
      if (i === retries) throw new Error('RATE_LIMIT');
      await sleep(Math.pow(2, i) * 1000 + Math.floor(Math.random() * 500));
      continue;
    }
    return res;
  }
  throw new Error('RATE_LIMIT');
}

async function getYTConfig() {
  const res = await fetch('https://www.youtube.com/', {
    headers: {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
    },
  });
  const html = await res.text();
  const apiKey = html.match(/"INNERTUBE_API_KEY"\s*:\s*"([^"]+)"/)?.[1];
  const clientVersion = html.match(/"INNERTUBE_CLIENT_VERSION"\s*:\s*"([^"]+)"/)?.[1];
  const visitorData = html.match(/"VISITOR_DATA"\s*:\s*"([^"]+)"/)?.[1] || '';
  if (!apiKey || !clientVersion) throw new Error('Could not extract InnerTube credentials.');
  return { apiKey, clientVersion, visitorData };
}

function buildYTHeaders(cfg) {
  return {
    'Content-Type': 'application/json',
    'X-YouTube-Client-Name': '1',
    'X-YouTube-Client-Version': cfg.clientVersion,
    'X-YouTube-Bootstrap-Logged-In': 'false',
    ...(cfg.visitorData ? { 'X-Goog-Visitor-Id': cfg.visitorData } : {}),
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
  };
}

async function fetchSearch(cfg, query, params = null, pages = 1, gl = REGION_CODE) {
  const out = [];
  let continuation = null;
  for (let p = 0; p < pages; p++) {
    const body = {
      context: {
        client: {
          clientName: 'WEB',
          clientVersion: cfg.clientVersion,
          hl: 'en',
          gl,
          ...(cfg.visitorData ? { visitorData: cfg.visitorData } : {}),
        },
      },
    };
    if (continuation) body.continuation = continuation;
    else {
      body.query = query;
      if (params) body.params = params;
    }
    try {
      const res = await fetchWithBackoff(`https://www.youtube.com/youtubei/v1/search?key=${cfg.apiKey}&prettyPrint=false`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-YouTube-Client-Name': '1',
          'X-YouTube-Client-Version': cfg.clientVersion,
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
        },
        body: JSON.stringify(body),
      });
      const json = await res.json();
      const sections =
        json.contents?.twoColumnSearchResultsRenderer?.primaryContents?.sectionListRenderer?.contents ||
        json.onResponseReceivedCommands?.[0]?.appendContinuationItemsAction?.continuationItems ||
        [];
      const items = [];
      let nextToken = null;
      for (const sec of sections) {
        if (sec.itemSectionRenderer?.contents) items.push(...sec.itemSectionRenderer.contents);
        else if (sec.continuationItemRenderer?.continuationEndpoint?.continuationCommand?.token) {
          nextToken = sec.continuationItemRenderer.continuationEndpoint.continuationCommand.token;
        }
      }
      for (const item of items) {
        const vr = item.videoRenderer;
        if (vr && vr.videoId) {
          const ownerRun = vr.ownerText?.runs?.[0] || {};
          const channelId = ownerRun.navigationEndpoint?.browseEndpoint?.browseId || '';
          const canonBase = ownerRun.navigationEndpoint?.browseEndpoint?.canonicalBaseUrl || '';
          const channelHandle = canonBase.startsWith('/@') ? canonBase.slice(1) : null;
          const badges = (vr.badges || []).map(b => b.metadataBadgeRenderer?.label || '').filter(Boolean);
          const isVerified = (vr.ownerBadges || []).some(b => /VERIFIED/i.test(b.metadataBadgeRenderer?.style || ''));
          if (isVerified && !badges.includes('Verified')) badges.push('Verified');
          const overlayStyles = (vr.thumbnailOverlays || []).map(o => o.thumbnailOverlayTimeStatusRenderer?.style || '').join(' ');
          const isLive = badges.some(b => /^LIVE$/i.test(b)) || /LIVE/i.test(overlayStyles) || (!vr.lengthText && !vr.publishedTimeText);
          const richThumb = vr.richThumbnail?.movingThumbnailRenderer?.movingThumbnailDetails?.thumbnails?.[0]?.url || '';
          const description = (vr.detailedMetadataSnippets?.[0]?.snippetText?.runs || []).map(r => r.text || '').join('').trim();
          const channelAvatar =
            vr.channelThumbnailSupportedRenderers?.channelThumbnailWithLinkRenderer?.thumbnail?.thumbnails?.[0]?.url ||
            vr.channelThumbnail?.thumbnails?.[0]?.url ||
            '';
          out.push({
            videoId: vr.videoId,
            title: vr.title?.runs?.[0]?.text || '',
            channelId,
            channelHandle,
            channelName: ownerRun.text || 'Unknown Creator',
            viewsText: vr.viewCountText?.simpleText || vr.viewCountText?.runs?.map(r => r.text).join('') || '0 views',
            publishedText: vr.publishedTimeText?.simpleText || (isLive ? 'Streamed 1 hour ago' : ''),
            duration: vr.lengthText?.simpleText || (isLive ? 'LIVE' : '0:00'),
            isLive,
            isShortShelf: false,
            badges,
            richThumb,
            description,
            channelAvatar,
          });
          continue;
        }
        const reels = item.reelShelfRenderer?.items || item.gridShelfViewModel?.contents || [];
        for (const r of reels) {
          const sr = r.shortsLockupViewModel || r.reelItemRenderer;
          if (!sr) continue;
          const vid = sr.onTap?.innertubeCommand?.reelWatchEndpoint?.videoId || sr.videoId || '';
          const title = sr.overlayMetadata?.primaryText?.content || sr.headline?.simpleText || '';
          if (!vid || !title) continue;
          const viewsText = sr.overlayMetadata?.secondaryText?.content || sr.viewCountText?.simpleText || '0 views';
          out.push({
            videoId: vid,
            title,
            channelId: '',
            channelHandle: null,
            channelName: 'YouTube Shorts',
            viewsText,
            publishedText: '',
            duration: '0:45',
            isLive: false,
            isShortShelf: true,
            badges: ['Shorts'],
            richThumb: '',
            description: '',
          });
        }
        const lv = item.lockupViewModel || item.richItemRenderer?.content?.lockupViewModel;
        if (lv && lv.contentId && lv.contentType === 'LOCKUP_CONTENT_TYPE_VIDEO') {
          const md = lv.metadata?.lockupMetadataViewModel || {};
          const title = md.title?.content || '';
          const rows = md.metadata?.contentMetadataViewModel?.metadataRows || [];
          const chName = rows[0]?.metadataParts?.[0]?.text?.content || 'Unknown Creator';
          const parts = (rows[1]?.metadataParts || []).map(x => x.text?.content || '');
          const viewsText = parts.find(x => /view/i.test(x)) || '0 views';
          const publishedText = parts.find(x => /ago|streamed/i.test(x)) || '';
          if (title) {
            out.push({
              videoId: lv.contentId,
              title,
              channelId: '',
              channelHandle: null,
              channelName: chName,
              viewsText,
              publishedText,
              duration: '0:00',
              isLive: false,
              isShortShelf: false,
              badges: [],
              richThumb: '',
              description: '',
            });
          }
        }
      }
      if (!nextToken) break;
      continuation = nextToken;
      await sleep(400);
    } catch (err) {
      if (err.message === 'RATE_LIMIT') throw err;
      break;
    }
  }
  return out;
}

async function run() {
  const ytCfg = await getYTConfig();
  const v2Feed = {};
  const v3Videos = [];
  const channelsMap = new Map();
  const capturedAtIso = new Date().toISOString();
  const nowMs = Date.now();
  const batchSize = 10;

  for (const topic of activeTopics) {
    const topicId = topic.id;
    const topicRegion = topic.region_code || REGION_CODE;
    const keywords = topic.keywords;
    const isCinemaNiche = CINEMA_NICHE_RE.test(topicId);
    const topicV2Map = new Map();
    const topicV3Map = new Map();

    for (let i = 0; i < keywords.length; i += batchSize) {
      const slice = keywords.slice(i, i + batchSize);
      await Promise.all(
        slice.map(async kw => {
          let results = [];
          try {
            const pToday = 'EgIIAg==';
            const pWeek = 'EgIIAw==';
            const isBreakingNiche = /(trailer|news|breaking|cricket|sport|ai_tools|stock|crypto|cinema)/i.test(String(topic.id || ''));
            // PT-EXPERIENCE-3: Prioritize relevance-first (null) + Weekly (EgIIAw==); only use Today-only on breaking niches
            const reqs = [
              fetchSearch(ytCfg, kw, null, 1, topicRegion).catch(() => []),
              fetchSearch(ytCfg, kw, pWeek, 1, topicRegion).catch(() => []),
            ];
            if (isBreakingNiche && keywords.indexOf(kw) < 2) {
              reqs.push(fetchSearch(ytCfg, kw, pToday, 1, topicRegion).catch(() => []));
            }
            results = (await Promise.all(reqs)).flat();
          } catch (err) {
            if (err.message === 'RATE_LIMIT') await sleep(2000);
            return;
          }

          results.forEach((item, rankIdx) => {
            if (!item.videoId || topicV2Map.has(item.videoId)) return;

            // GITHUB-SORT-2: Filter livestreams & cricket live spam from cinema/entertainment niches
            if (isCinemaNiche && (item.isLive || LIVE_OR_CRICKET_SPAM_RE.test(item.title))) {
              crawlStats.filtered_live_or_corrupt++;
              return;
            }

            const views = parseCompactCount(item.viewsText) || 0;
            const parsedAgeHrs = parseAgeTextToHours(item.publishedText);
            const maxAgeDays = (views >= 50000 || /(science|space|history|4k|nature|diy|wildlife|documentar|walk)/i.test(String(topic.id || ''))) ? 180 : 45;
            if (parsedAgeHrs !== null && parsedAgeHrs > 24 * maxAgeDays) return;

            if (isCorruptViews(views, parsedAgeHrs, item.badges)) {
              crawlStats.filtered_live_or_corrupt++;
              return;
            }

            const ageHours = parsedAgeHrs !== null ? Math.max(0.5, parsedAgeHrs) : views >= 50000 ? 8760 : 720;
            const lifetimeVph = ageHours > 0 && views > 0 ? Math.round(views / ageHours) : 0;

            // GITHUB-SORT-2: Real stateful delta current_vph from prev_views.json (>= 25m old, <= 48h old)
            let currentVph = Math.round(views / Math.max(2, ageHours));
            let hasRealDelta = false;
            const prev = prevViewsMap[item.videoId];
            if (prev && typeof prev.views === 'number' && typeof prev.ts === 'number') {
              const dtSecs = (nowMs - prev.ts) / 1000;
              if (dtSecs >= 1440 && dtSecs <= 48 * 3600) {
                const dv = Math.max(0, views - prev.views);
                let rawDelta = Math.round((dv / dtSecs) * 3600);
                // PT-EXPERIENCE-3: YouTube view-rounding spike guard (100K/1M step over <3h on >=1M videos)
                if (views >= 1000000 && dv > 0 && (dv % 100000 === 0 || dv % 1000000 === 0) && dtSecs < 3 * 3600) {
                  rawDelta = Math.min(rawDelta, Math.max(Math.round(lifetimeVph * 2.2), 5000));
                }
                currentVph = Math.min(500000, rawDelta);
                hasRealDelta = true;
                crawlStats.delta_vph_hits++;
              }
            }

            const performance = computePulseScore(lifetimeVph, ageHours, currentVph);
            let momentum = 0; // 2=Surging, 1=Rising, 0=Steady, -1=Fading
            if (hasRealDelta) {
              if (currentVph >= 1.4 * lifetimeVph && currentVph >= 30) momentum = 2;
              else if (currentVph >= 1.1 * lifetimeVph && currentVph >= 20) momentum = 1;
              else if (currentVph < 0.6 * lifetimeVph && ageHours > 12) momentum = -1;
            }

            const durSec = parseDurationSec(item.duration);
            const format = durSec > 0 && durSec <= 62 ? 'short' : 'long';
            const channelId =
              item.channelId ||
              'legacy_' + Buffer.from(item.channelName || 'Creator').toString('hex').slice(0, 20);
            const isSynthShort = item.channelName === 'YouTube Shorts' || channelId === 'legacy_596f7554756265205368';
            // PT-EXPERIENCE-3: Keep synthetic 45s YouTube Shorts shelf placeholders out of regular video slots
            if (isSynthShort) return;

            if (!isSynthShort && !channelsMap.has(channelId)) {
              channelsMap.set(channelId, {
                channel_id: channelId,
                handle: item.channelHandle,
                name: item.channelName,
                subscriber_count: null,
                avatar_url: item.channelAvatar || null,
                recent_view_samples: [],
              });
            }
            if (!isSynthShort && views > 0) {
              const chObj = channelsMap.get(channelId);
              if (chObj && chObj.recent_view_samples.length < 20) {
                chObj.recent_view_samples.push(views);
              }
            }

            // Compact v2 row: [0:id, 1:title, 2:channel, 3:views, 4:time_ago, 5:dur, 6:lifetime_vph, 7:performance, 8:momentum, 9:current_vph, 10:accel, 11:outlier, 12:dur_sec, 13:richThumb, 14:badges, 15:isShortShelf]
            topicV2Map.set(item.videoId, [
              item.videoId,
              item.title,
              item.channelName,
              views,
              item.publishedText,
              item.duration,
              lifetimeVph,
              performance,
              momentum,
              currentVph,
              0,
              1,
              durSec,
              item.richThumb || '',
              item.badges || [],
              item.isShortShelf ? 1 : 0,
            ]);

            topicV3Map.set(item.videoId, {
              video_id: item.videoId,
              channel_id: channelId,
              channel_name: item.channelName,
              niche_slug: topicId,
              title: item.title,
              views,
              vph: lifetimeVph,
              current_vph: currentVph,
              has_real_delta: hasRealDelta,
              performance,
              momentum,
              duration_sec: durSec,
              duration_text: item.duration,
              format,
              published_text: item.publishedText,
              is_live: !!item.isLive,
              badges: item.badges || [],
              rich_thumb: item.richThumb || '',
              description: item.description || '',
              keyword_rank: rankIdx + 1,
              source_keyword: kw,
              thumbnail_url: `https://i.ytimg.com/vi/${item.videoId}/hqdefault.jpg`,
              channel_avatar: item.channelAvatar || '',
            });
          });
        })
      );
      await sleep(250);
    }

    // GITHUB-SORT-2: Pre-sort every category array directly on GitHub by current_vph DESC, tie-breaker performance DESC
    const allRows = Array.from(topicV2Map.values());
    const longRows = allRows
      .filter(r => !r[15])
      .sort((a, b) => (b[9] || 0) - (a[9] || 0) || (b[7] || 0) - (a[7] || 0));
    const shortRows = allRows
      .filter(r => r[15])
      .sort((a, b) => (b[3] || 0) - (a[3] || 0))
      .slice(0, 15);
    const mergedRows = [...longRows.slice(0, 150 - shortRows.length), ...shortRows].map(r => r.slice(0, 15));
    v2Feed[topicId] = mergedRows;
    if (mergedRows.length === 0) crawlStats.failed_niches.push(topicId);

    const keepIds = new Set(mergedRows.map(r => r[0]));
    for (const [vid, vObj] of topicV3Map.entries()) {
      if (keepIds.has(vid)) v3Videos.push(vObj);
    }
  }

  // Enrich top 40 UC channels subscriber counts
  const chanMaxVph = new Map();
  for (const v of v3Videos) {
    if (v.channel_id && v.channel_id.startsWith('UC')) {
      chanMaxVph.set(v.channel_id, Math.max(chanMaxVph.get(v.channel_id) || 0, v.current_vph || v.vph || 0));
    }
  }
  const topChans = Array.from(chanMaxVph.entries())
    .sort((a, b) => b[1] - a[1])
    .slice(0, 40)
    .map(x => x[0]);
  for (let i = 0; i < topChans.length; i += 5) {
    await Promise.all(
      topChans.slice(i, i + 5).map(async cid => {
        try {
          const res = await fetchWithBackoff(
            `https://www.youtube.com/youtubei/v1/browse?key=${ytCfg.apiKey}&prettyPrint=false`,
            {
              method: 'POST',
              headers: {
                'Content-Type': 'application/json',
                'X-YouTube-Client-Name': '1',
                'X-YouTube-Client-Version': ytCfg.clientVersion,
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
              },
              body: JSON.stringify({
                context: { client: { clientName: 'WEB', clientVersion: ytCfg.clientVersion, hl: 'en', gl: REGION_CODE } },
                browseId: cid,
              }),
            },
            1
          );
          const json = await res.json();
          const m = JSON.stringify(json.header || {}).match(/([\d.,]+\s*[KMB]?)\s+subscribers/i);
          const subs = m ? parseCompactCount(m[1]) : null;
          if (subs !== null && channelsMap.has(cid)) {
            channelsMap.get(cid).subscriber_count = subs;
          }
        } catch (_) {}
      })
    );
    await sleep(150);
  }

  // Enrich top 25 videos with exact publishDate, tags, like_count
  const ytHeaders = buildYTHeaders(ytCfg);
  const clientCtx = {
    clientName: 'WEB',
    clientVersion: ytCfg.clientVersion,
    hl: 'en',
    gl: REGION_CODE,
    ...(ytCfg.visitorData ? { visitorData: ytCfg.visitorData } : {}),
  };
  const topVids = [...v3Videos]
    .filter(v => v.channel_name !== 'YouTube Shorts')
    .sort((a, b) => (b.current_vph || b.vph || 0) - (a.current_vph || a.vph || 0))
    .slice(0, 25);
  const metaEnrich = new Map();
  for (let i = 0; i < topVids.length; i += 5) {
    await Promise.all(
      topVids.slice(i, i + 5).map(async v => {
        let pubDate = '';
        let ytCat = '';
        let tags = [];
        let likeCount = null;
        try {
          const res = await fetchWithBackoff(
            `https://www.youtube.com/youtubei/v1/player?key=${ytCfg.apiKey}&prettyPrint=false`,
            { method: 'POST', headers: ytHeaders, body: JSON.stringify({ context: { client: clientCtx }, videoId: v.video_id }) },
            1
          );
          const json = await res.json();
          const mf = json.microformat?.playerMicroformatRenderer || {};
          const vd = json.videoDetails || {};
          pubDate = mf.publishDate || mf.uploadDate || '';
          ytCat = mf.category || '';
          tags = Array.isArray(vd.keywords) ? vd.keywords.slice(0, 15) : [];
        } catch (_) {}
        try {
          const res = await fetchWithBackoff(
            `https://www.youtube.com/youtubei/v1/next?key=${ytCfg.apiKey}&prettyPrint=false`,
            { method: 'POST', headers: ytHeaders, body: JSON.stringify({ context: { client: clientCtx }, videoId: v.video_id }) },
            1
          );
          const s = JSON.stringify(await res.json());
          if (!pubDate) {
            const dm = s.match(/"dateText":\{"simpleText":"([^"]+)"\}/);
            if (dm && dm[1]) {
              const ts = Date.parse(dm[1]);
              if (Number.isFinite(ts)) pubDate = new Date(ts).toISOString();
            }
          }
          const lm =
            s.match(/"accessibilityText":"([^"]*?like this video along with ([\d.,]+(?:\s*(?:thousand|million|[KMB]))?) other people[^"]*)"/i) ||
            s.match(/"accessibilityText":"([\d.,]+(?:\s*(?:thousand|million|[KMB]))?)\s+likes"/i);
          if (lm) likeCount = parseCompactCount(lm[2] || lm[1]);
        } catch (_) {}
        if (pubDate || tags.length || likeCount !== null) {
          metaEnrich.set(v.video_id, { published_at: pubDate, yt_category: ytCat, tags, like_count: likeCount });
        }
      })
    );
    await sleep(120);
  }

  for (const v of v3Videos) {
    const enr = metaEnrich.get(v.video_id);
    if (!enr) continue;
    if (enr.published_at) {
      v.published_at = enr.published_at;
      const ts = Date.parse(enr.published_at);
      if (Number.isFinite(ts) && ts > 0 && v.views > 0) {
        const hrs = Math.max(0.25, (Date.now() - ts) / 3600000);
        v.vph = Math.round(v.views / hrs);
        if (!v.has_real_delta) {
          v.current_vph = Math.min(500000, Math.round(v.views / Math.max(2, hrs)));
        }
      }
    }
    if (enr.yt_category) v.yt_category = enr.yt_category;
    if (enr.tags.length) v.tags = enr.tags;
    if (enr.like_count !== null) v.like_count = enr.like_count;
  }

  // Final drop of synthetic Shorts & >30d videos
  const maxAgeMs = 30 * 24 * 3600 * 1000;
  const droppedIds = new Set();
  const filteredVideos = v3Videos.filter(v => {
    if (v.channel_name === 'YouTube Shorts' || v.channel_id === 'legacy_596f7554756265205368') {
      droppedIds.add(v.video_id);
      return false;
    }
    if (v.published_at) {
      const ts = Date.parse(v.published_at);
      if (Number.isFinite(ts) && nowMs - ts > maxAgeMs) {
        droppedIds.add(v.video_id);
        return false;
      }
    }
    return true;
  });
  if (droppedIds.size > 0) {
    for (const k of Object.keys(v2Feed)) {
      v2Feed[k] = (v2Feed[k] || []).filter(row => !droppedIds.has(row[0]));
    }
  }
  v3Videos.length = 0;
  v3Videos.push(...filteredVideos);

  // Multi-topic viral consensus within shard (full cross-shard viral merge also runs in merge-and-publish)
  const occ = {};
  for (const v of v3Videos) occ[v.video_id] = (occ[v.video_id] || 0) + 1;
  for (const v of v3Videos) {
    if (occ[v.video_id] > 1) v.is_viral = true;
  }

  crawlStats.duration_ms = Date.now() - CRAWL_START;
  const v3Payload = {
    schema_version: 3,
    shard_id: `shard-${SHARD_ID}`,
    workflow: 'mesh-audit.yml',
    region_code: REGION_CODE,
    captured_at: capturedAtIso,
    crawl_stats: crawlStats,
    channels: Array.from(channelsMap.values()),
    videos: v3Videos,
  };

  fs.writeFileSync(path.join(__dirname, 'validator_data.json'), JSON.stringify(v2Feed));
  fs.writeFileSync(path.join(__dirname, 'validator_data_v3.json'), JSON.stringify(v3Payload));
  console.log(
    `[Mesh Validator v3] Done in ${crawlStats.duration_ms}ms | Videos: ${v3Videos.length} | Channels: ${channelsMap.size} | DeltaVPH: ${crawlStats.delta_vph_hits} | Filtered: ${crawlStats.filtered_live_or_corrupt} | 429s: ${crawlStats.http_429_count}`
  );
}

run().catch(err => {
  console.error('FATAL Execution Error:', err);
  process.exit(1);
});

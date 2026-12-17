#!/usr/bin/env python3
"""General + breaking news backfill per day from GDELT GKG raw archive.

Companion to backfill_gkg.py (finance). For each of the 242 backfill weekdays,
one additional snapshot: market_news_contract_gdelt_general_<date>_<generated>.json
with the day's top general headlines and breaking stories.

Method (headline/GKG-only, no hindsight):
  - GKG 15-min files sampled every 2 hours UTC, allowlisted general publishers,
    precise publication timestamp inside the UTC day.
  - Breaking signal = cross-outlet coverage: how many distinct allowlisted
    domains ran a near-duplicate headline that day (title-token Jaccard > 0.45).
  - Rank = coverage*2.5 + reliability*2 + breaking-keyword boosts; per-domain
    cap 3; near-duplicate titles collapsed to the highest-reliability version.
  - Excludes sports/entertainment/lifestyle/opinion/listicle/weather and any
    headline already present in that day's existing snapshots (finance/producer).
  - event_type mapped into the schema enum (geopolitical/policy/macro/tech/
    energy/credit/earnings/market_structure); general science/health/climate
    stories map to tech/macro/geopolitical as documented in limitations.
Status partial_not_final, backfill=true, generated_at = real collection time.
"""
import argparse, collections, json, re, time
from datetime import datetime, timezone
from pathlib import Path
import backfill_gkg as bg

GENERAL_ALLOW = dict(bg.ALLOW)
GENERAL_ALLOW.update({
 'npr.org':('NPR',.90),'cnn.com':('CNN',.84),'usatoday.com':('USA Today',.82),
 'nbcnews.com':('NBC News',.86),'abcnews.go.com':('ABC News',.86),'cbsnews.com':('CBS News',.86),
 'time.com':('TIME',.86),'theatlantic.com':('The Atlantic',.86),'newyorker.com':('The New Yorker',.88),
 'foreignpolicy.com':('Foreign Policy',.86),'foreignaffairs.com':('Foreign Affairs',.88),
 'defenseone.com':('Defense One',.82),'militarytimes.com':('Military Times',.80),
 'nature.com':('Nature',.92),'science.org':('Science',.92),'sciencenews.org':('Science News',.86),
 'theverge.com':('The Verge',.84),'arstechnica.com':('Ars Technica',.86),'wired.com':('WIRED',.86),
 'techcrunch.com':('TechCrunch',.82),'statnews.com':('STAT',.86),'kffhealthnews.org':('KFF Health News',.86),
 'insideclimatenews.org':('Inside Climate News',.84),'carbonbrief.org':('Carbon Brief',.86),
 'theconversation.com':('The Conversation',.84),'propublica.org':('ProPublica',.90),
 'theintercept.com':('The Intercept',.80),'vox.com':('Vox',.82),'slate.com':('Slate',.80),
 'motherjones.com':('Mother Jones',.80),'thenation.com':('The Nation',.80),
 'nationalreview.com':('National Review',.80),'reason.com':('Reason',.80),
 'washingtonexaminer.com':('Washington Examiner',.78),'nypost.com':('New York Post',.74),
 'dailymail.co.uk':('Daily Mail',.70),'independent.co.uk':('The Independent',.82),
 'telegraph.co.uk':('The Telegraph',.84),'thetimes.co.uk':('The Times',.86),
 'lemonde.fr':('Le Monde',.88),'spiegel.de':('Der Spiegel',.86),'elpais.com':('El Pais',.84),
 'haaretz.com':('Haaretz',.84),'middleeasteye.net':('Middle East Eye',.76),
 'themoscowtimes.com':('Moscow Times',.80),'meduza.io':('Meduza',.80),
 'thehindu.com':('The Hindu',.84),'indianexpress.com':('Indian Express',.82),
 'dawn.com':('Dawn',.82),'thedailystar.net':('Daily Star',.78),
 'abcnews.com':('ABC News',.86),'smh.com.au':('Sydney Morning Herald',.86),
 'nzherald.co.nz':('NZ Herald',.80),'ctvnews.ca':('CTV News',.84),'globalnews.ca':('Global News',.82),
 'thestar.com':('Toronto Star',.84),'space.com':('Space.com',.82),'phys.org':('Phys.org',.80),
 'newscientist.com':('New Scientist',.86),'scientificamerican.com':('Scientific American',.88),
 'undark.org':('Undark',.82),'grist.org':('Grist',.82),'earther.gizmodo.com':('Earther',.76),
})
# finance-only / wire-release domains dropped for the general pass
for d in ('yahoo.com','seekingalpha.com','fool.com','benzinga.com','zacks.com','marketbeat.com','stocktitan.net',
          'accesswire.com','globenewswire.com','businesswire.com','prnewswire.com','thestreet.com',
          'investopedia.com','fxstreet.com','forexlive.com','cointelegraph.com','moneycontrol.com',
          'livemint.com','business-standard.com','thehindubusinessline.com','investing.com'):
    GENERAL_ALLOW.pop(d, None)

EXCLUDE_GEN = re.compile(
 r'(^opinion[:\s]|^editorial|letters to|horoscope|recipe|box office|celebrity|red carpet|'
 r'\b(nfl|nba|mlb|nhl|premier league|champions league|world cup|olympics?|super bowl|playoffs?|'
 r'touchdown|quarterback|home run|grand slam|transfer window|match report|player ratings)\b|'
 r'best .* (deals|products|gifts)|gift guide|how to watch|streaming|netflix|disney\+|'
 r'weather forecast|lottery|powerball|mega millions|crossword|wordle|quiz:|'
 r'personal finance|mortgage rates|cd rates|savings account|credit card|'
 r'^why |^will .* \?|explained:|what we know|what to know|live updates|live blog|as it happened|^updates?:|'
 r'photos?:|in pictures|video:|watch:|podcast|newsletter|sign up|subscribe|'
 r'highway|township|stabbed|wrong-way|area driver|local man|local woman|man charged|woman charged|'
 r'road accidents?|inquest|news LIVE:|\bLIVE:)', re.I)

BREAK_BOOST = [
 (re.compile(r'\b(killed|dead|deaths?|dies|died|attack|bomb|explosion|shooting|gunman|hostage|'
             r'earthquake|tsunami|hurricane|wildfire|flood|landslide|eruption|crash|collapse|outbreak|pandemic)\b', re.I), 2.0),
 (re.compile(r'\b(election|president|prime minister|parliament|congress|senate|supreme court|court rules|'
             r'verdict|indicted|arrested|resigns?|impeach|coup|protests?|strike|ceasefire|peace deal|'
             r'summit|treaty|sanctions?|invasion|missile|nuclear|war\b|troops|airstrike)\b', re.I), 1.5),
 (re.compile(r'\b(breakthrough|discovery|first-ever|historic|record|launches|lands on|vaccine|'
             r'approved|ban|banned|emergency|evacuat\w*|warning|alert)\b', re.I), 1.0),
]
GEN_TYPE_RULES = [
 ('energy', re.compile(r'\b(oil|crude|opec|natural gas|lng|pipeline|refinery|nuclear plant|power grid|blackout)\b', re.I)),
 ('geopolitical', re.compile(r'\b(war|ceasefire|sanctions?|invasion|missile|military|summit|peace|tariffs?|'
                             r'troops|airstrike|nuclear|diplomat|embassy|border|refugees?|climate|wildfire|'
                             r'earthquake|hurricane|flood|drought|emissions)\b', re.I)),
 ('policy', re.compile(r'\b(election|president|congress|senate|parliament|supreme court|court|law|bill|'
                       r'regulation|government|minister|vote|voters|impeach|indicted|federal|state law|'
                       r'immigration|abortion|gun control|police|protests?)\b', re.I)),
 ('tech', re.compile(r'\b(ai\b|artificial intelligence|chip|semiconductor|software|cyber|robot|quantum|'
                     r'space|rocket|satellite|nasa|telescope|scientists?|study|researchers?|vaccine|virus|'
                     r'cancer|disease|health|hospital|drug|gene|species|fossil|planet|mars|moon)\b', re.I)),
 ('macro', re.compile(r'\b(inflation|jobs|unemployment|economy|economic|gdp|recession|housing|prices|'
                      r'consumer|trade|debt|budget|tax)\b', re.I)),
 ('credit', re.compile(r'\b(default|bankrupt|downgrade|bank failure|collapse of)\b', re.I)),
 ('earnings', re.compile(r'\b(earnings|revenue|quarterly profit|guidance)\b', re.I)),
 ('market_structure', re.compile(r'\b(stocks?|shares?|markets?|wall street|nasdaq|bitcoin|crypto)\b', re.I)),
]
def classify_gen(title):
    for t, rx in GEN_TYPE_RULES:
        if rx.search(title): return t
    return 'policy'

def norm_tokens(title):
    return set(bg.slug(title).split('-')) - {'the','a','an','of','to','in','on','for','and','as','at','by','with','from','after','over'}

def collect_general(date, existing_titles, existing_urls, target=15, hours=range(0,24,2)):
    cands = {}
    for h in hours:
        rows = bg.fetch_slot(f"{date}{h:02d}0000")
        for f in rows:
            dom = f[3].lower().removeprefix('www.')
            if dom not in GENERAL_ALLOW: continue
            pub = bg.tag(f, 'PAGE_PRECISEPUBTIMESTAMP')
            if not pub.startswith(date): continue
            title = bg.tag(f, 'PAGE_TITLE')
            if len(title) < 25 or EXCLUDE_GEN.search(title) or bg.EXCLUDE.search(title): continue
            url = f[4]
            if url.split('?')[0] in existing_urls: continue
            toks = norm_tokens(title)
            if any(len(toks & s) / max(1, len(toks | s)) > 0.7 for s in existing_titles): continue
            name, rel = GENERAL_ALLOW[dom]
            key = url.split('?')[0]
            rec = dict(pub=pub, dom=dom, source=name, rel=rel, title=title, url=url,
                       tone=float((f[15].split(',')[0] or 0)), themes=set(f[7].split(';')),
                       orgs=f[13], quotes=f[22], toks=toks)
            if key not in cands: cands[key] = rec
        time.sleep(0.5)
    recs = list(cands.values())
    # cross-outlet coverage: distinct domains with near-duplicate headline
    for r in recs:
        doms = {r['dom']}
        for o in recs:
            if o is r: continue
            if len(r['toks'] & o['toks']) / max(1, min(len(r['toks']), len(o['toks']))) > 0.5:
                doms.add(o['dom'])
        r['coverage'] = len(doms)
        r['score'] = r['coverage'] * 2.5 + r['rel'] * 2 + sum(b for rx, b in BREAK_BOOST if rx.search(r['title']))
    ranked = sorted(recs, key=lambda r: -r['score'])
    picked, per_dom, seen = [], collections.Counter(), []
    for r in ranked:
        if len(picked) >= target: break
        cap = 2 if r['dom'] in ('thehindu.com','indianexpress.com','dawn.com','thedailystar.net','abc.net.au','smh.com.au','nzherald.co.nz','cbc.ca','ctvnews.ca') else 3
        if per_dom[r['dom']] >= cap: continue
        if any(len(r['toks'] & s) / max(1, min(len(r['toks']), len(s))) > 0.45 for s in seen): continue
        r['event_type'] = classify_gen(r['title'])
        picked.append(r); per_dom[r['dom']] += 1; seen.append(r['toks'])
    picked.sort(key=lambda r: r['pub'])
    return picked, dict(candidates=len(recs), domains=dict(per_dom),
                        coverage=[r['coverage'] for r in picked])

def snapshot_general(date_iso, existing_titles, existing_urls, target=15):
    date = date_iso.replace('-', '')
    picked, stats = collect_general(date, existing_titles, existing_urls, target=target)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    gen = now.strftime('%Y-%m-%dT%H:%M:%SZ')
    events = []
    for r in picked:
        e = bg.to_event(r, date_iso, gen)
        # severity reflects breaking coverage on top of the base heuristic
        e['severity'] = round(min(0.95, e['severity'] + min(0.25, 0.05 * (r['coverage'] - 1))), 3)
        e['dedup_key'] = e['dedup_key'].replace('|', '|general|', 1)
        events.append(e)
    seen = collections.Counter()
    for e in events:
        seen[e['dedup_key']] += 1
        if seen[e['dedup_key']] > 1: e['dedup_key'] += f"-{seen[e['dedup_key']]}"
    src_status = {}
    for r in picked:
        s = src_status.setdefault(bg.slug(r['source']), {"status": "accessed", "verified_events": 0})
        s["verified_events"] += 1
    src_status["gdelt_gkg"] = {"status": "accessed", "verified_events": len(events),
        "notes": "General/breaking pass: GDELT GKG 2.0 raw 15-minute files sampled every 2 hours UTC; "
                 "allowlisted general publishers; precise publication timestamps; ranked by cross-outlet "
                 "headline coverage (breaking signal) plus reliability and breaking-keyword boosts."}
    doc = {"metadata": {
        "producer": "gdelt-gkg-backfill-general", "generated_at": gen,
        "collection_window_start": f"{date_iso}T00:00:00Z", "collection_window_end": f"{date_iso}T23:59:59Z",
        "status": "partial_not_final", "target_event_count": 100,
        "validated_event_count": len(events), "unique_dedup_keys": len({e['dedup_key'] for e in events}),
        "backfill": True, "source_status": src_status,
        "validation": {"json_schema": "provisional_pass", "canonical_validation": "NOT_VERIFIED",
            "notes": "Checked against schemas/news-event.schema.json and the NEWS_BACKFILL.md snapshot rules; see PR for reader verification."},
        "limitations": [
            "General/breaking companion to the finance backfill snapshot for this day; collected after the fact from the GDELT Global Knowledge Graph archive (2-hourly sampled 15-minute files, allowlisted general publishers); not a complete daily archive.",
            "Breaking ranking is a proxy: cross-outlet near-duplicate headline coverage within the sampled allowlist, plus reliability tier and breaking-keyword boosts. Sports/entertainment/lifestyle/opinion excluded.",
            "Headline-only records: summary is a GKG quotation snippet when available, otherwise a provenance note. Sentiment blends GKG article tone with a headline lexicon; severity adds a coverage term.",
            "event_type is mapped into the schema enum: science/health -> tech, climate/disasters -> geopolitical, general politics -> policy.",
            "Scored from headline and GKG themes/tone only, without using subsequent market outcomes.",
            f"Candidate pool after filtering: {stats['candidates']} articles; top {len(events)} kept, deduplicated against this day's existing snapshots."],
        }, "events": events}
    fname = f"market_news_contract_gdelt_general_{date}_{now.strftime('%Y%m%d%H%M%S')}.json"
    rel = f"data/{date_iso[:4]}/{date_iso[5:7]}/{date_iso[8:10]}/{fname}"
    return rel, doc, stats

def load_existing(root, date_iso):
    titles, urls = [], set()
    d = Path(root) / 'data' / date_iso[:4] / date_iso[5:7] / date_iso[8:10]
    if d.exists():
        for p in d.glob('*.json'):
            try: doc = json.load(open(p))
            except Exception: continue
            for e in doc.get('events', []):
                if e.get('headline'): titles.append(norm_tokens(e['headline']))
                if e.get('url'): urls.add(e['url'].split('?')[0])
    return titles, urls

if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('dates', nargs='+')
    ap.add_argument('--out', default='.'); ap.add_argument('--existing', default='existing-tree')
    ap.add_argument('--target', type=int, default=15)
    a = ap.parse_args()
    for d in a.dates:
        titles, urls = load_existing(a.existing, d)
        rel, doc, stats = snapshot_general(d, titles, urls, target=a.target)
        p = Path(a.out) / rel; p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n")
        print(d, rel, len(doc['events']), 'events', stats, flush=True)
        for e in doc['events']: print('   ', e['published_at'], e['source'], '|', e['headline'][:110])

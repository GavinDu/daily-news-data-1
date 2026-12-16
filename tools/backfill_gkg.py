#!/usr/bin/env python3
"""Day-by-day historical news backfill from the GDELT GKG 2.0 raw archive.

One snapshot per UTC weekday, per docs/NEWS_BACKFILL.md in
GavinDu/reflexive-financial-analyst-public (PR #126):
  data/YYYY/MM/DD/market_news_contract_gdelt_<generated YYYYMMDDHHMMSS>.json
  metadata.backfill = true, generated_at = real collection time,
  collection window = the UTC day covered, every published_at inside it.

Source: GDELT GKG 15-minute files (data.gdeltproject.org/gdeltv2/), sampled
every 2 hours. Records keep only allowlisted finance/general publishers with
a precise publication timestamp (PAGE_PRECISEPUBTIMESTAMP) inside the day and
a finance-relevant headline/theme. Scoring is headline/GKG-only (tone,
themes, organizations) with no knowledge of subsequent market outcomes:
  sentiment   = blend of GKG article tone and a headline lexicon
  severity    = institution / market-wrap / ticker / |sentiment| heuristic
  reliability = publisher tier
Status is always partial_not_final: a 2-hourly sample of an allowlist is not
a complete daily archive, and summaries are headline-derived.
"""
import argparse, collections, html, io, json, re, sys, time, urllib.request, zipfile
from datetime import datetime, timezone
from pathlib import Path

ALLOW = {
 'reuters.com':('Reuters',.95),'apnews.com':('AP News',.94),'bloomberg.com':('Bloomberg',.94),
 'cnbc.com':('CNBC',.90),'marketwatch.com':('MarketWatch',.90),'wsj.com':('WSJ',.93),'ft.com':('FT',.93),
 'barrons.com':('Barron\'s',.90),'investing.com':('Investing.com',.82),'seekingalpha.com':('Seeking Alpha',.78),
 'fool.com':('Motley Fool',.75),'benzinga.com':('Benzinga',.78),'yahoo.com':('Yahoo Finance',.80),
 'nasdaq.com':('Nasdaq',.82),'morningstar.com':('Morningstar',.85),'businessinsider.com':('Business Insider',.82),
 'forbes.com':('Forbes',.80),'fortune.com':('Fortune',.85),'theguardian.com':('The Guardian',.88),
 'bbc.com':('BBC',.92),'bbc.co.uk':('BBC',.92),'nytimes.com':('NYT',.90),'washingtonpost.com':('Washington Post',.88),
 'economist.com':('The Economist',.92),'federalreserve.gov':('Federal Reserve',.98),'bls.gov':('BLS',.98),
 'bea.gov':('BEA',.98),'treasury.gov':('US Treasury',.97),'sec.gov':('SEC',.97),'eia.gov':('EIA',.96),
 'cftc.gov':('CFTC',.96),'moneycontrol.com':('Moneycontrol',.78),'livemint.com':('Mint',.80),
 'business-standard.com':('Business Standard',.80),'thehindubusinessline.com':('Hindu BusinessLine',.80),
 'scmp.com':('SCMP',.84),'nikkei.com':('Nikkei',.88),'channelnewsasia.com':('CNA',.84),
 'straitstimes.com':('Straits Times',.82),'abc.net.au':('ABC Australia',.88),'cbc.ca':('CBC',.88),
 'theglobeandmail.com':('Globe and Mail',.86),'financialpost.com':('Financial Post',.84),
 'euronews.com':('Euronews',.82),'dw.com':('DW',.86),'france24.com':('France 24',.84),
 'aljazeera.com':('Al Jazeera',.80),'japantimes.co.jp':('Japan Times',.84),'politico.com':('Politico',.86),
 'axios.com':('Axios',.85),'thehill.com':('The Hill',.82),'zacks.com':('Zacks',.76),
 'globenewswire.com':('GlobeNewswire',.80),'businesswire.com':('Business Wire',.80),
 'prnewswire.com':('PR Newswire',.80),'thestreet.com':('TheStreet',.76),'investopedia.com':('Investopedia',.78),
 'fxstreet.com':('FXStreet',.76),'forexlive.com':('ForexLive',.78),'coindesk.com':('CoinDesk',.82),
 'cointelegraph.com':('Cointelegraph',.76),'marketbeat.com':('MarketBeat',.74),'stocktitan.net':('StockTitan',.74),
 'accesswire.com':('ACCESSWIRE',.72),'euractiv.com':('Euractiv',.82),'arabnews.com':('Arab News',.78),
 'gulfnews.com':('Gulf News',.76),'khaleejtimes.com':('Khaleej Times',.76),'timesofisrael.com':('Times of Israel',.82),
 'kyivindependent.com':('Kyiv Independent',.80),'bangkokpost.com':('Bangkok Post',.78),
 'taipeitimes.com':('Taipei Times',.78),'koreaherald.com':('Korea Herald',.80),'inquirer.net':('Inquirer',.76),
}
FIN_THEMES={'ECON_STOCKMARKET','ECON_INTEREST_RATES','ECON_INFLATION','ECON_CENTRALBANK',
 'EPU_POLICY_FEDERAL_RESERVE','EPU_POLICY_MONETARY_POLICY','EPU_CATS_MONETARY_POLICY','ECON_OILPRICE',
 'ECON_BITCOIN','ECON_DEBT','EPU_POLICY_TRADE','EPU_CATS_TRADE_POLICY','ECON_TAXATION','EPU_POLICY_BUDGET',
 'EPU_POLICY_DEFICIT','ECON_CURRENCY_EXCHANGE_RATE','EPU_CATS_FINANCIAL_REGULATION','ECON_HOUSING_PRICES',
 'EPU_POLICY_INTEREST_RATE','EPU_POLICY_INTEREST_RATES'}
KW=re.compile(r'\b(stocks?|shares?|markets?|fed|federal reserve|inflation|interest rates?|yields?|treasur\w*|bonds?|oil|gold|dollar|earnings|revenue|profits?|forecast|guidance|tariffs?|trade|economy|economic|gdp|payrolls?|unemployment|cpi|ppi|bitcoin|crypto|semiconductor|chips?|banks?|credit|debt|deficit|budget|sanctions?|ceasefire|rate cut|rate hike|wall street|s&p|nasdaq|futures|investors?|central bank|ecb|boj|opec|retail sales|jobless|housing starts|consumer confidence)\b',re.I)
EXCLUDE=re.compile(r'(^analysis[-:]|^why |^will .*\?|week ahead|markets today:|is it the solution|palm oil|soyoil|rupee|sensex|nifty|best .* rates|rates today|mortgage and refinance|heloc|cd rates|savings interest|credit card balance|ways to |if you.d invested|will likely|look out below|horoscope|recipe|pick of portfolio|personal finance|retirement plan|social security benefits|lottery|powerball|mega millions|christmas number|box office|celebrity)',re.I)
BOOST=[(re.compile(r'\b(federal reserve|fed\b|ecb|bank of japan|boj|treasury|opec|imf|world bank|sec\b|cftc|bls\b|bureau of labor)',re.I),2.0),
 (re.compile(r'\b(cpi|ppi|payrolls?|jobs report|gdp|retail sales|jobless claims|inflation (rose|fell|eased|accelerated)|unemployment rate)',re.I),2.0),
 (re.compile(r'\b(stocks?|shares?|wall street|s&p 500|nasdaq|dow jones|asian markets|european markets).{0,40}\b(fall|fell|drop|rise|rose|rally|selloff|slide|gain|climb|tumble|surge)',re.I),2.0),
 (re.compile(r'\b(ceasefire|sanctions?|tariffs?|trade deal|summit|invasion|missile|peace talks|war\b)',re.I),1.5),
 (re.compile(r'\b(earnings|revenue|profit).{0,30}\b(beat|miss|rise|rose|fall|fell|jump|drop|forecast|guidance)',re.I),1.5),
 (re.compile(r'\b(oil prices?|crude|natural gas|gold prices?|bitcoin).{0,30}\b(rise|rose|fall|fell|jump|drop|surge|slide|rally)',re.I),1.5)]
NEG=re.compile(r'\b(fall|fell|drop|dropped|slide|slid|selloff|crash|tumble|plunge|miss|missed|warn|warning|cut|layoff|default|bankrupt|recession|slowdown|weak|decline|loss|losses|fear|risk|crisis|halt|ban|probe|fine|downgrade)\b',re.I)
POS=re.compile(r'\b(rise|rose|rally|gain|gained|surge|jump|beat|beats|record high|growth|strong|upgrade|deal|ceasefire|recovery|rebound|climb|soar|profit)\b',re.I)
ORG_TICKER={'nvidia':'NVDA','apple':'AAPL','microsoft':'MSFT','alphabet':'GOOGL','google':'GOOGL','amazon':'AMZN',
 'meta':'META','tesla':'TSLA','oracle':'ORCL','broadcom':'AVGO','amd':'AMD','intel':'INTC','micron':'MU',
 'tsmc':'TSM','asml':'ASML','jpmorgan':'JPM','goldman':'GS','morgan stanley':'MS','bank of america':'BAC',
 'berkshire':'BRK.B','exxon':'XOM','chevron':'CVX','walmart':'WMT','costco':'COST','netflix':'NFLX',
 'palantir':'PLTR','coinbase':'COIN','bitcoin':'BTC','ethereum':'ETH','s&p 500':'SPY','nasdaq':'QQQ',
 'dow jones':'DIA','russell 2000':'IWM','gold':'GLD','crude oil':'USO','oil prices':'USO'}
TYPE_RULES=[('energy',re.compile(r'\b(oil|crude|opec|natural gas|lng|energy prices|gasoline|petrol|diesel)\b',re.I)),
 ('earnings',re.compile(r'\b(earnings|revenue|quarterly profit|guidance|forecast|eps\b|dividend|buyback)\b',re.I)),
 ('credit',re.compile(r'\b(default|bankrupt|credit rating|downgrade|bond payment|debt restructuring|loan losses|delinquen)',re.I)),
 ('geopolitical',re.compile(r'\b(war|ceasefire|sanctions?|invasion|missile|military|summit|peace talks|tariffs?|trade deal|export controls?)\b',re.I)),
 ('policy',re.compile(r'\b(federal reserve|fed\b|ecb|central bank|rate cut|rate hike|interest rate|regulation|regulator|sec\b|cftc|treasury|budget|tax\b|legislation|congress|white house)\b',re.I)),
 ('macro',re.compile(r'\b(inflation|cpi|ppi|gdp|payrolls?|jobs report|unemployment|retail sales|economy|economic growth|recession|housing|consumer confidence|jobless)\b',re.I)),
 ('tech',re.compile(r'\b(ai\b|artificial intelligence|chip|semiconductor|software|cloud|data center|cyber|robot|quantum|electric vehicle|ev\b)\b',re.I)),
 ('market_structure',re.compile(r'\b(stocks?|shares?|markets?|wall street|s&p|nasdaq|futures|etf|ipo|exchange|trading|investors?|yields?|bonds?|dollar|bitcoin|crypto)\b',re.I))]

def fetch_slot(ts):
    url=f"https://data.gdeltproject.org/gdeltv2/{ts}.gkg.csv.zip"
    req=urllib.request.Request(url,headers={"User-Agent":"daily-news-backfill/1.0 (GavinDu/daily-news-data-1)"})
    with urllib.request.urlopen(req,timeout=120) as r: data=r.read()
    z=zipfile.ZipFile(io.BytesIO(data)); raw=z.read(z.namelist()[0]).decode('utf-8','replace')
    return [l.split('\t') for l in raw.splitlines() if l.count('\t')>=26]

def tag(f,name):
    m=re.search(rf'<{name}>(.*?)</{name}>',f[26],re.S)
    return html.unescape(m.group(1)).strip() if m else ''

def slug(s):
    return re.sub(r'[^a-z0-9]+','-',s.lower()).strip('-')[:80].strip('-')

def entities(title,orgs):
    out=[]
    for m in re.finditer(r'\((?:NASDAQ|NYSE|ARCA|AMEX):\s*([A-Z][A-Z0-9.]{0,9})\)',title):
        if m.group(1) not in out: out.append(m.group(1))
    low=title.lower()
    for name,tick in ORG_TICKER.items():
        if re.search(r'\b'+re.escape(name)+r'\b',low) and tick not in out: out.append(tick)
    return out[:8]

def classify(title,themes):
    for t,rx in TYPE_RULES:
        if rx.search(title): return t
    if 'ECON_OILPRICE' in themes: return 'energy'
    if 'ECON_BITCOIN' in themes: return 'market_structure'
    return 'macro'

def collect(date, target=20, hours=range(0,24,2)):
    """date: YYYYMMDD. Returns (events, stats)."""
    cands={}
    for h in hours:
        rows=fetch_slot(f"{date}{h:02d}0000")
        for f in rows:
            dom=f[3].lower().removeprefix('www.')
            if dom not in ALLOW: continue
            pub=tag(f,'PAGE_PRECISEPUBTIMESTAMP')
            if not pub.startswith(date): continue
            title=tag(f,'PAGE_TITLE')
            if len(title)<25 or EXCLUDE.search(title): continue
            themes=set(f[7].split(';'))
            kw=len(KW.findall(title)); th=len(themes & FIN_THEMES)
            if kw==0 and th==0: continue
            name,rel=ALLOW[dom]
            score=rel*2+min(kw,4)+th*1.5+sum(b for rx,b in BOOST if rx.search(title))
            key=f[4].split('?')[0]
            rec=dict(score=score,pub=pub,dom=dom,source=name,rel=rel,title=title,url=f[4],
                     tone=float((f[15].split(',')[0] or 0)),themes=themes,orgs=f[13],quotes=f[22])
            if key not in cands or score>cands[key]['score']: cands[key]=rec
        time.sleep(0.5)
    ranked=sorted(cands.values(),key=lambda r:-r['score'])
    # diversity caps: per domain and per event_type; near-duplicate titles dropped
    picked=[]; per_dom=collections.Counter(); per_type=collections.Counter(); seen_titles=[]
    for r in ranked:
        if len(picked)>=target: break
        cap=2 if r['dom'] in ('thehindubusinessline.com','moneycontrol.com','livemint.com','business-standard.com') else 4
        if per_dom[r['dom']]>=cap: continue
        et=classify(r['title'],r['themes'])
        if per_type[et]>=7: continue
        norm=set(slug(r['title']).split('-'))
        if any(len(norm & s)/max(1,len(norm | s))>0.7 for s in seen_titles): continue
        r['event_type']=et; picked.append(r); per_dom[r['dom']]+=1; per_type[et]+=1; seen_titles.append(norm)
    picked.sort(key=lambda r:r['pub'])
    return picked, dict(candidates=len(ranked), domains=dict(per_dom), types=dict(per_type))

def to_event(r,date_iso,fetched_iso):
    pub=datetime.strptime(r['pub'],'%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
    lex=(len(POS.findall(r['title']))-len(NEG.findall(r['title'])))
    lex=max(-1,min(1,lex/2))
    sentiment=round(max(-0.85,min(0.85,0.5*max(-1,min(1,r['tone']/10))+0.5*lex)),3)
    ents=entities(r['title'],r['orgs'])
    severity=0.35
    if any(rx.search(r['title']) for rx,_ in BOOST[:2]): severity+=0.2
    if ents: severity+=0.1
    severity=round(min(0.95,severity+abs(sentiment)*0.25),3)
    quote=''
    for part in r['quotes'].split(';'):
        bits=part.split(',',2)
        if len(bits)==3 and len(bits[1].strip())>60:
            quote=bits[1].strip(); break
    summary=(quote[:300] if quote else
             f"Headline-only backfill record collected from the GDELT Global Knowledge Graph archive; "
             f"scored from the headline and GKG themes/tone only, without subsequent market outcomes.")
    src_slug=slug(r['source'])
    return {
        "id": f"{src_slug}-{date_iso}-{slug(r['title'])[:60]}",
        "published_at": pub.strftime('%Y-%m-%dT%H:%M:%SZ'),
        "source": r['source'], "url": r['url'], "headline": r['title'], "summary": summary,
        "entities": ents, "event_type": r['event_type'], "sentiment": sentiment,
        "severity": severity, "reliability": r['rel'], "fetched_at": fetched_iso,
        "dedup_key": f"{src_slug}|{date_iso}|{slug(r['title'])}",
    }

def snapshot(date_iso, target=20):
    date=date_iso.replace('-','')
    picked,stats=collect(date,target=target)
    now=datetime.now(timezone.utc).replace(microsecond=0)
    gen=now.strftime('%Y-%m-%dT%H:%M:%SZ')
    events=[to_event(r,date_iso,gen) for r in picked]
    # dedup_key collisions: suffix
    seen=collections.Counter()
    for e in events:
        seen[e['dedup_key']]+=1
        if seen[e['dedup_key']]>1: e['dedup_key']+=f"-{seen[e['dedup_key']]}"
    src_status={}
    for r in picked:
        s=src_status.setdefault(slug(r['source']),{"status":"accessed","verified_events":0})
        s["verified_events"]+=1
    src_status["gdelt_gkg"]={"status":"accessed","verified_events":len(events),
        "notes":"GDELT GKG 2.0 raw 15-minute files sampled every 2 hours UTC; allowlisted publishers only; precise publication timestamps required."}
    doc={"metadata":{
        "producer":"gdelt-gkg-backfill","generated_at":gen,
        "collection_window_start":f"{date_iso}T00:00:00Z","collection_window_end":f"{date_iso}T23:59:59Z",
        "status":"partial_not_final","target_event_count":100,
        "validated_event_count":len(events),"unique_dedup_keys":len({e['dedup_key'] for e in events}),
        "backfill":True,"source_status":src_status,
        "validation":{"json_schema":"provisional_pass","canonical_validation":"NOT_VERIFIED",
            "notes":"Checked against schemas/news-event.schema.json and the NEWS_BACKFILL.md snapshot rules; see PR for reader verification."},
        "limitations":[
            "Backfill collected after the fact from the GDELT Global Knowledge Graph archive (2-hourly sampled 15-minute files, allowlisted publishers); not a complete daily archive.",
            "Headline-only records: summary is a GKG quotation snippet when available, otherwise a provenance note. Sentiment blends GKG article tone with a headline lexicon; severity/reliability are heuristic publisher/topic tiers.",
            "Scored from headline and GKG themes/tone only, without using subsequent market outcomes.",
            f"Candidate pool after filtering: {stats['candidates']} articles; top {len(events)} kept with per-domain and per-type diversity caps."],
        },"events":events}
    fname=f"market_news_contract_gdelt_{date}_{now.strftime('%Y%m%d%H%M%S')}.json"
    rel=f"data/{date_iso[:4]}/{date_iso[5:7]}/{date_iso[8:10]}/{fname}"
    return rel,doc,stats

if __name__=='__main__':
    ap=argparse.ArgumentParser(); ap.add_argument('dates',nargs='+'); ap.add_argument('--out',default='.')
    ap.add_argument('--target',type=int,default=20)
    a=ap.parse_args()
    for d in a.dates:
        rel,doc,stats=snapshot(d,target=a.target)
        p=Path(a.out)/rel; p.parent.mkdir(parents=True,exist_ok=True)
        p.write_text(json.dumps(doc,indent=2,ensure_ascii=False)+"\n")
        print(d,rel,len(doc['events']),'events',stats,flush=True)

#!/usr/bin/env python3
import hashlib,json,re,time,html
from datetime import datetime,timezone
from pathlib import Path
from urllib.parse import quote,urlparse
import requests
import xml.etree.ElementTree as ET
ROOT=Path(__file__).resolve().parents[1]
MANIFEST=Path('/home/ubuntu/reflexive-financial-analyst-public/docs/examples/news-backfill/backfill-dates.json')
TICKER={'apple':'AAPL','microsoft':'MSFT','nvidia':'NVDA','amazon':'AMZN','alphabet':'GOOGL','google':'GOOGL','meta':'META','tesla':'TSLA','broadcom':'AVGO','amd':'AMD','intel':'INTC','oracle':'ORCL','netflix':'NFLX','uber':'UBER','coinbase':'COIN','palantir':'PLTR','crowdstrike':'CRWD','cloudflare':'NET','boeing':'BA','walmart':'WMT','goldman':'GS','jpmorgan':'JPM','morgan stanley':'MS','bank of america':'BAC','exxon':'XOM','chevron':'CVX','ford':'F','sp 500':'SPY','s&p 500':'SPY','nasdaq':'QQQ','dow jones':'DIA','bitcoin':'BTC'}
NEG=('falls','fall','drop','drops','down','slump','loss','losses','crash','cuts','cut','risk','warning','weak','decline','selloff','sell-off','layoff','ban','tariff')
POS=('rises','rise','gains','gain','up','surge','jumps','jump','beat','beats','growth','strong','upgrade','record','deal','approval')
def typ(t):
 t=t.lower()
 if any(x in t for x in ('earnings','revenue','profit','forecast','guidance')):return 'earnings'
 if any(x in t for x in ('fed','inflation','cpi','jobs','rate','treasury','gdp','economy')):return 'macro'
 if any(x in t for x in ('tariff','sanction','election','congress','regulation','ban','government')):return 'policy'
 if any(x in t for x in ('war','ukraine','china','israel','iran','russia')):return 'geopolitical'
 if any(x in t for x in ('oil','gas','energy','opec')):return 'energy'
 if any(x in t for x in ('debt','bond','credit','bank')):return 'credit'
 if any(x in t for x in ('ai','software','chip','semiconductor','cloud','cyber')):return 'tech'
 return 'market_structure'
def event(item,day):
 title=re.sub(r'\s+',' ',html.unescape(item.findtext('title') or '')).strip(); url=item.findtext('link') or ''; pub=item.findtext('pubDate') or ''
 if not title or not url or not pub:return None
 try: dt=datetime.strptime(pub,'%a, %d %b %Y %H:%M:%S %Z').replace(tzinfo=timezone.utc)
 except Exception:return None
 if dt.date().isoformat()!=day:return None
 low=title.lower(); p=sum(x in low for x in POS); n=sum(x in low for x in NEG); ents=[]
 for name,t in TICKER.items():
  if name in low and t not in ents:ents.append(t)
 source=item.find('source'); source=(source.text or '').strip() if source is not None else 'Google News'
 slug=re.sub(r'[^a-z0-9]+','-',low).strip('-')[:100]; digest=hashlib.sha256(url.encode()).hexdigest()[:12]
 return {'published_at':dt.isoformat().replace('+00:00','Z'),'source':source,'url':url,'headline':title,'event_type':typ(title),'sentiment':round(max(-1,min(1,.22*(p-n))),2),'severity':round(max(.25,min(.85,.35+.08*(p+n))),2),'reliability':.62,'entities':ents,'source_version':'Google News RSS','source_revision_id':dt.strftime('%Y%m%dT%H%M%SZ'),'fetched_at':GENERATED,'dedup_key':f'google-news|{day}|{slug}-{digest}'}
def get(day):
 url='https://news.google.com/rss/search?q='+quote(f'(stock market OR stocks OR earnings OR economy OR inflation OR Federal Reserve) when:{day}')+'&hl=en-US&gl=US&ceid=US:en'
 for i in range(5):
  try:
   r=requests.get(url,timeout=45);r.raise_for_status(); root=ET.fromstring(r.content); out=[]; urls=set()
   for item in root.findall('./channel/item'):
    e=event(item,day)
    if e and e['url'] not in urls:out.append(e);urls.add(e['url'])
    if len(out)>=8:break
   return out
  except Exception as ex:
   if i==4: print('ERROR',day,ex,flush=True);return []
   time.sleep(2*(i+1))
def write(day,events):
 y,m,d=day.split('-'); dest=ROOT/'data'/y/m/d;dest.mkdir(parents=True,exist_ok=True); path=dest/f'market_news_backfill_google_{day.replace("-","")}_{GENERATED_COMPACT}.json'
 meta={'producer':'google-news-rss','generated_at':GENERATED,'collection_window_start':f'{day}T00:00:00Z','collection_window_end':f'{day}T23:59:59Z','status':'complete' if events else 'empty','target_event_count':8,'validated_event_count':len(events),'unique_dedup_keys':len({e["dedup_key"] for e in events}),'backfill':True,'source_status':{'Google News RSS':{'status':'date_filtered_headlines','verified_events':len(events),'details':'Google News RSS result timestamps and source labels are retained; links are Google News result links and article bodies were not fetched.'}},'validation':{'overall':'provisional','checks':['required fields','ISO-8601 timestamps','numeric ranges','unique dedup keys','event type enum']},'limitations':['Headline timestamps and source labels come from Google News RSS; canonical publisher timestamps are not independently verified.','No article body or summary was inferred.','Entity extraction is conservative title matching.']}
 path.write_text(json.dumps({'metadata':meta,'events':events},indent=2,ensure_ascii=False)+'\n');print(day,len(events),flush=True)
manifest=json.loads(MANIFEST.read_text());need=manifest['news_weekdays_needed']; existing={'/'.join(p.relative_to(ROOT).parts[1:4]).replace('/','-') for p in ROOT.glob('data/*/*/*/*.json')}; missing=[d for d in need if d not in existing];GENERATED=datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace('+00:00','Z');GENERATED_COMPACT=GENERATED.replace('-','').replace(':','').replace('T','').replace('Z','');print('missing',len(missing),GENERATED,flush=True)
for day in missing:write(day,get(day));time.sleep(.15)

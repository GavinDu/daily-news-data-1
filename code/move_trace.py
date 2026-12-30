#!/usr/bin/env python3
"""Each evening: is there a new big move, and what was in the news around it?

Every record is an explanation after the fact. It tests no cause and predicts nothing.
The size rule, the order marks and the case file come from the finance repo
(reflexive.causes, Rust core). This file reads prices and news, checks the price,
sorts headlines and writes records. It lives outside the finance repo.

  move_trace.py run    --root DIR --news CLONE [--fetch] [--push]     the evening job
  move_trace.py replay --root DIR --news CLONE --first D --last D     a trial on past days
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import fcntl
import functools
import importlib.util
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
from reflexive.causes.cases import case_file
from reflexive.causes.contracts import BigMoveRule, CauseOccurrence, SessionClock
from reflexive.causes.moves import MarketSeries, find_big_moves

HERE = Path(__file__).resolve().parent
NY, UTC = ZoneInfo("America/New_York"), dt.timezone.utc
CFG = json.loads((HERE / "config.json").read_text())
RULE = BigMoveRule()
COIN = "BTC-USD"
BRANCH = "move-traces"
ONLY_PRODUCER = ""  # a trial can keep to one kind of source
RUN_AT = dt.time(20, 30)
LOOK_BACK = 7  # calendar days an evening looks at again, so a late price or fix is seen
LABEL = "Explanation after the fact. Not a tested cause and not a forecast."
VERB = (r"rise|rises|rose|rising|fall|falls|fell|falling|drop|drops|dropped|slip|slips|slide|slides|slid|sink|sinks|sank|"
        r"tumbl\w*|plung\w*|plummet\w*|crash\w*|surge\w*|soar\w*|jump\w*|spike\w*|climb\w*|gain|gains|gained|rall(?:y|ies|ied)|"
        r"rebound\w*|retreat\w*|sell-?off|rout|slump\w*|higher|lower|record (?:high|low)|steady|eases?|firms?|weakens?|strengthens?|"
        r"hits?|below|above|mixed|dips?|extends?|swings?|whipsaw\w*|reverse\w*")
REASON = re.compile(
    r"\b(as|after|on|amid|following|because|due to|over|fuels?|sparks?|triggers?|drives?|"
    r"lifts?|spurs?|why|here's|boosts?|weighs?|hopes?|fears?|worr(?:y|ies))\b", re.I)


def words(pattern: str) -> re.Pattern:
    return re.compile(rf"(?<![\w-])(?:{pattern})(?![\w-])", re.I)


KINDS = {k: words(v) for k, v in CFG["kinds"].items()}
OWN = {m: words(v["words"]) for m, v in CFG["markets"].items()}
MOVED = re.compile(rf"\b(?:{VERB})\b", re.I)
UP = re.compile(
    r"\b(ris\w+|rose|surg\w+|soar\w*|jump\w*|spik\w+|climb\w*|gain\w*|rall\w+|"
    r"rebound\w*|higher|record high|highest|strengthen\w*|firms?|boosts?)\b", re.I)
DOWN = re.compile(
    r"\b(fall\w*|fell|drop\w*|slip\w*|slid\w*|sink\w*|sank|tumbl\w+|plung\w+|plummet\w*|crash\w*|retreat\w*|"
    r"sell-?off|rout|slump\w*|lower|lowest|weaken\w*|dips?|eases?|sheds?)\b", re.I)
ANY_MARKET = words("|".join(v["words"] for v in CFG["markets"].values()))


# -- prices ----------------------------------------------------------------


class Prices:
    """Daily bars of one symbol, as the price files hold them."""

    def __init__(self, days, opens, closes, adjusted, payouts):
        self.days, self.payouts = list(days), np.asarray(payouts, float)
        self.closes, self.adjusted = np.asarray(closes, float), np.asarray(adjusted, float)
        self.opens = np.asarray(opens, float) * self.adjusted / self.closes

    @classmethod
    def read(cls, path: Path, last: dt.date) -> Prices | None:
        if not path.exists():
            return None
        rows = {}
        for r in csv.DictReader(path.read_text().splitlines()):
            day = dt.date.fromisoformat(r["date"][:10])
            # A bar of tomorrow's bitcoin day is still being made at 8:30 PM.
            if day <= last and r["close"] and float(r["close"]) > 0:
                rows[day] = r
        if not rows:
            return None
        col = lambda k, r: float(r.get(k) or "nan")  # noqa: E731
        used = [rows[d] for d in sorted(rows)]
        adjusted = [col("adj_close", r) if r.get("adj_close") else col("close", r) for r in used]
        return cls(sorted(rows), [col("open", r) for r in used], [col("close", r) for r in used],
                   adjusted, [float(r.get("dividends") or 0) for r in used])

    def series(self, symbol: str) -> MarketSeries:
        opens = None if symbol == COIN else self.opens
        return MarketSeries(symbol, tuple(self.days), self.adjusted, opens)

    def multiple(self, day: dt.date, way: int = 1) -> float | None:
        """The move of one day in normal daily moves of the 60 sessions before it."""
        if day not in self.days or (i := self.days.index(day)) < 41:
            return None
        steps = np.diff(np.log(self.adjusted[max(0, i - 61):i + 1]))
        usual = steps[:-1].std(ddof=1)
        return float(way * steps[-1] / usual) if usual > 0 else None


def file_name(symbol: str) -> str:
    return re.sub(r"[^A-Za-z0-9.-]", "_", symbol) + ".csv"


def fetch_prices(folder: Path, today: dt.date) -> list[str]:
    """Fresh daily bars from Yahoo into this job's own folder. Returns what failed."""
    import yfinance  # only on the Mac

    folder.mkdir(parents=True, exist_ok=True)
    failed = []
    start = today - dt.timedelta(days=5 * 366)  # payouts of past years are needed too
    for m, v in CFG["markets"].items():
        for symbol in filter(None, (m, v["partner"])):
            try:
                bars = yfinance.Ticker(symbol).history(start=str(start), auto_adjust=False, actions=True)
                rows = [[i.date(), b["Open"], b["Close"], b.get("Adj Close", b["Close"]), b.get("Dividends", 0)]
                        for i, b in bars.iterrows() if b["Close"] == b["Close"]]
                if len(rows) < 100:
                    raise ValueError(f"only {len(rows)} days")
                part = folder / (file_name(symbol) + ".part")
                with part.open("w", newline="") as f:
                    csv.writer(f).writerows([["date", "open", "close", "adj_close", "dividends"], *rows])
                part.replace(folder / file_name(symbol))
            except Exception as err:  # one bad symbol must not stop the others
                failed.append(f"{symbol}: {type(err).__name__}")
    return failed


def missing_payout(p: Prices, day: dt.date) -> bool:
    """Was a payout due about now, none is recorded, and is the fall about its size?"""
    i = p.days.index(day)
    near = lambda d, y: abs((d - day.replace(year=y, day=min(day.day, 28))).days) <= 10  # noqa: E731
    if any(p.payouts[k] > 0 for k in range(max(0, i - 10), i + 1)):
        return False
    past = [p.payouts[k] / p.closes[k] for y in (day.year - 1, day.year - 2, day.year - 3)
            for k in range(len(p.days)) if p.payouts[k] > 0 and near(p.days[k], y)]
    fall = -np.log(p.adjusted[i] / p.adjusted[i - 1])
    gap = -np.log(p.opens[i] / p.adjusted[i - 1]) if p.opens[i] == p.opens[i] else fall
    return bool(len(past) >= 2 and fall > 0 and gap >= 0.8 * fall and max(past) >= 0.5 * fall)


def check_price(market: str, p: Prices, partner: Prices | None, day: dt.date, up: bool) -> tuple[str, str]:
    """ok, in_doubt or unchecked, with the reason in words."""
    cfg = CFG["markets"][market]
    if cfg["partner"] is None:
        return "ok", "no payout is possible"
    if missing_payout(p, day):
        return "in_doubt", "a payout is usual at this time of year and none is recorded"
    other = partner.multiple(day, cfg["way"]) if partner else None
    if other is None:
        return "unchecked", f"no price for {cfg['partner']} that day"
    agrees = (other if up else -other) >= CFG["price_check"]["partner_normal_moves"]
    return ("ok" if agrees else "in_doubt"), f"{cfg['partner']} moved {other:+.1f} normal days"


# -- news ------------------------------------------------------------------


def git_read(clone: str, *what: str) -> str:
    return subprocess.run(["git", "-C", clone, *what], capture_output=True, text=True, check=True).stdout


@functools.lru_cache(maxsize=64)
def snapshot_names(clone: str, commit: str) -> tuple[str, ...]:
    return tuple(git_read(clone, "ls-tree", "-r", "--name-only", commit, "data/").split())


@functools.lru_cache(maxsize=256)
def snapshot(clone: str, commit: str, name: str) -> dict:
    return json.loads(git_read(clone, "show", f"{commit}:{name}"))


def read_news(clone: Path, first: dt.date, last: dt.date, now: dt.datetime, ref="origin/main") -> list[dict]:
    """Stories of these UTC days in the news archive, once each, none later than now."""
    commit = git_read(str(clone), "rev-parse", ref).strip()
    lo, hi = first.strftime("data/%Y/%m/%d"), (last + dt.timedelta(1)).strftime("data/%Y/%m/%d")
    stories = {}
    for name in snapshot_names(str(clone), commit):
        if not lo <= name[:15] <= hi or not name.endswith(".json"):
            continue
        add_stories(stories, snapshot(str(clone), commit, name), first, now)
    return sorted(stories.values(), key=lambda s: s["at"])


def add_stories(stories: dict, snapshot: dict, first: dt.date, now: dt.datetime) -> None:
    producer = str(snapshot["metadata"].get("producer"))
    if not producer.startswith(ONLY_PRODUCER):
        return
    clock = producer not in CFG["date_only_producers"]
    for e in snapshot["events"]:
        at = dt.datetime.fromisoformat(e["published_at"].replace("Z", "+00:00"))
        if at.date() < first or at > now:
            continue
        key = re.sub(r"\W+", " ", e["headline"].lower()).strip()
        if key not in stories or (clock and not stories[key]["clock"]):
            stories[key] = dict(at=at, clock=clock, headline=e["headline"].strip()[:290], source=e["source"],
                                url=e["url"], severity=float(e.get("severity") or 0),
                                kinds=[k for k, rx in KINDS.items() if rx.search(e["headline"])])


def later_news(clone: Path, day: dt.date) -> dict:
    """The hours after the day's news file, from the same source (GDELT), on big-move days only."""
    spec = importlib.util.spec_from_file_location("backfill_gkg", clone / "tools" / "backfill_gkg.py")
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    now = dt.datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    events, faults = [], []
    for d, hour in [*((day, h) for h in range(19, 24)), (day + dt.timedelta(1), 0)]:
        try:
            picked, _ = tool.collect(d.strftime("%Y%m%d"), target=20, hours=[hour])
            events += [tool.to_event(r, d.isoformat(), now) for r in picked]
        except Exception as err:
            faults.append(f"news of {d} {hour}:00 UTC: {type(err).__name__}")
    return {"metadata": {"producer": "gdelt-gkg-move-day"}, "events": events, "faults": faults}


def reports_a_move(headline: str) -> bool:
    return bool(ANY_MARKET.search(headline) and MOVED.search(headline))


def says_same_way(headline: str, market: str, up: bool) -> int:
    """1 if the first move after the market's name goes the same way, -1 if the other way, 0 if unclear."""
    at = OWN[market].search(headline)
    rest = headline[at.end():] if at else ""
    first = min(((m.start(), way) for way, rx in ((True, UP), (False, DOWN)) if (m := rx.search(rest))), default=None)
    return 0 if first is None else 1 if first[1] == up else -1


def pick(stories: list[dict], market: str, clock: SessionClock, up: bool) -> tuple[list[dict], list[dict]]:
    """Market reports that may name the reason, and other news near this market."""
    since = clock.previous_close_at - dt.timedelta(hours=1)
    here = [s for s in stories if s["at"] >= since]
    near = set(CFG["near"][market])
    reports, news = [], []
    for s in here:
        own = bool(OWN[market].search(s["headline"]))
        close = len(near & set(s["kinds"]))
        if own and MOVED.search(s["headline"]):
            during = s["at"] >= (clock.open_at or clock.previous_close_at)
            score = (3 * bool(REASON.search(s["headline"])) + 2 * during + min(close, 2) + s["severity"]
                     + says_same_way(s["headline"], market, up))
            reports.append((score, s))
        elif close and not reports_a_move(s["headline"]):
            news.append((close + own + s["severity"], s))
    best = lambda xs: [s for _, s in sorted(xs, key=lambda x: (-x[0], x[1]["at"]))[:5]]  # noqa: E731
    return best(reports), best(news)


# -- one evening -----------------------------------------------------------


def session_clock(market: str, previous: dt.date, day: dt.date) -> SessionClock:
    if market == COIN:  # its day runs from midnight to midnight UTC
        start = dt.datetime.combine(day, dt.time(0), UTC)
        return SessionClock(previous_close_at=start, close_at=start + dt.timedelta(days=1))
    at = lambda d, h, m: dt.datetime.combine(d, dt.time(h, m), NY)  # noqa: E731
    return SessionClock(previous_close_at=at(previous, 16, 0), open_at=at(day, 9, 30), close_at=at(day, 16, 0))


def scheduled(first: dt.date, last: dt.date) -> list[CauseOccurrence]:
    return [CauseOccurrence(cause_id=r["cause"], day=r["date"], set_in_advance=True, title=r["cause"].replace("_", " "))
            for r in csv.DictReader((HERE / "scheduled-dates.csv").read_text().splitlines())
            if first <= dt.date.fromisoformat(r["date"]) <= last]


def trace(move, stories: list[dict], live: bool) -> dict:
    """The finder's case file for one move, with the headlines sorted for reading."""
    clock = session_clock(move.instrument, move.previous_session, move.session)
    reports, news = pick(stories, move.instrument, clock, move.change > 0)
    occurrences = scheduled(move.session - dt.timedelta(LOOK_BACK), move.session)
    for s, is_report in [*((s, True) for s in reports), *((s, False) for s in news)]:
        occurrences.append(CauseOccurrence(
            cause_id="news-" + (s["kinds"] or ["other"])[0].replace("_", "-"),
            day=min(s["at"].astimezone(UTC if move.instrument == COIN else NY).date(), move.session),
            known_at=s["at"] if s["clock"] else None, knowledge_basis="live" if live else "backfill",
            reports_price_move=is_report, title=s["headline"], source_refs=(s["url"][:300],)))
    file = case_file(move, clock, occurrences)
    order = {t.occurrence.title: t.order for t in file.traced}
    show = lambda s: dict(at=s["at"].strftime("%Y-%m-%dT%H:%MZ") if s["clock"] else str(s["at"].date()),  # noqa: E731
                          source=s["source"], headline=s["headline"], url=s["url"], kinds=s["kinds"],
                          order=order.get(s["headline"], "too_late"))
    return dict(market_reports=[show(s) for s in reports], other_news=[show(s) for s in news],
                scheduled=[f"{t.occurrence.day} {t.occurrence.title}" for t in file.traced if t.occurrence.set_in_advance],
                case_file=file.model_dump(mode="json"))


def evening(root: Path, prices: Path, clone: Path, day: dt.date, *, live: bool, extra=None) -> dict:
    """Look at the last week again, record this day, and list what is new to tell."""
    now = dt.datetime.combine(day, RUN_AT, NY)
    state_file = root / "state.json"
    state = json.loads(state_file.read_text()) if state_file.exists() else {"moves": {}}
    known, tell, faults, closes = state["moves"], [], [], {}
    try:
        stories = read_news(clone, day - dt.timedelta(LOOK_BACK + 4), day, now)
    except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError) as err:
        stories, _ = [], faults.append(f"news archive: {type(err).__name__}")
    todays = [s for s in stories if s["at"].astimezone(NY).date() == day]
    if not todays:
        faults.append("no news for this day yet")
    market_day = day.weekday() < 5 and str(day) not in CFG["us_market_holidays"]
    found, fetched, covered = {}, {}, {}
    for market, cfg in CFG["markets"].items():
        p = Prices.read(prices / file_name(market), day)
        if p is None or len(p.days) < 62:
            faults.append(f"no prices for {market}")
            continue
        covered[market] = set(p.days)
        if p.days[-1] != day and (market == COIN or market_day):
            faults.append(f"no price today for {market}")
        partner = Prices.read(prices / file_name(cfg["partner"]), day) if cfg["partner"] else None
        if p.days[-1] == day:
            closes[market] = dict(close=round(p.closes[-1], 4), change_pct=round(100 * (p.adjusted[-1] / p.adjusted[-2] - 1), 2),
                                  normal_moves=round(p.multiple(day) or 0, 2))
        largest = 0.0
        for move in find_big_moves(p.series(market), RULE):
            # A repeat within five sessions belongs to the first. It is news again only if it is bigger.
            worth_telling = move.starts_move or move.multiple > largest
            largest = move.multiple if move.starts_move else max(largest, move.multiple)
            if (day - move.session).days <= LOOK_BACK:
                verdict = check_price(market, p, partner, move.session, move.change > 0)
                found[f"{move.session}/{market}"] = (move, worth_telling, *verdict)
    for key in sorted(found):
        move, worth_telling, status, why = found[key]
        old = known.get(key)
        entry = dict(session=str(move.session), market=move.instrument, name=CFG["markets"][move.instrument]["name"],
                     change_pct=round(100 * (np.exp(move.change) - 1), 1), normal_moves=round(move.multiple, 1),
                     starts=move.starts_move, price=status, price_note=why,
                     first_seen=old["first_seen"] if old else str(day), evenings=(old["evenings"] if old else 0),
                     told=bool(old and old["told"]), doubt_told=bool(old and old.get("doubt_told")))
        if not old or old["last_seen"] != str(day):
            entry["evenings"] += 1
        entry["last_seen"] = str(day)
        if live and extra and status != "in_doubt" and not (old and old.get("later_news")) and move.session not in fetched:
            more = fetched[move.session] = extra(move.session)
            pool = {re.sub(r"\W+", " ", s["headline"].lower()).strip(): s for s in stories}
            add_stories(pool, more, day - dt.timedelta(LOOK_BACK + 4), now)
            stories = sorted(pool.values(), key=lambda s: s["at"])
            faults += more["faults"]
        entry["later_news"] = bool(old and old.get("later_news")) or move.session in fetched
        if status == "in_doubt":
            if entry["evenings"] >= CFG["price_check"]["doubt_evenings"] and worth_telling and not entry["doubt_told"]:
                tell.append(dict(kind="price_in_doubt", id=key, name=entry["name"], session=entry["session"],
                                 change_pct=entry["change_pct"], why=why))
                entry["doubt_told"] = True
        else:
            seen = trace(move, stories, live)
            keep = old.get("trace") if old else None
            # Headlines can disappear from the look-back window; the fuller file stays.
            if keep and len(keep["market_reports"]) + len(keep["other_news"]) > len(seen["market_reports"]) + len(seen["other_news"]):
                seen = keep
            entry["trace"] = seen
            if worth_telling and not entry["told"]:
                tell.append(dict(kind="big_move" if move.starts_move else "move_goes_on", id=key, name=entry["name"], session=entry["session"],
                                 change_pct=entry["change_pct"], normal_moves=entry["normal_moves"], price=status,
                                 market_reports=seen["market_reports"][:3], other_news=seen["other_news"][:3],
                                 scheduled=[s for s in seen["scheduled"] if s.startswith(entry["session"])], label=LABEL))
                entry["told"] = True
        known[key] = entry
    # A move already told that a corrected price took away again.
    for key, old in known.items():
        recent = (day - dt.date.fromisoformat(old["session"])).days <= LOOK_BACK
        priced = dt.date.fromisoformat(old["session"]) in covered.get(old["market"], ())
        if recent and key not in found and priced and old["price"] != "withdrawn":
            if old["told"]:
                tell.append(dict(kind="withdrawn", id=key, name=old["name"], session=old["session"],
                                 change_pct=old["change_pct"], why="the price was corrected"))
            old["price"] = "withdrawn"
    if str(day) > CFG["calendar_ends"]:
        faults.append("the list of scheduled dates has run out")
    record = dict(label=LABEL, day=str(day), config_version=CFG["version"], basis="live" if live else "replay",
                  written_at=dt.datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"), market_day=market_day, prices=closes,
                  # Kept on quiet days too, so there is something fair to compare with later.
                  news=dict(stories=len(todays), kinds={k: sum(k in s["kinds"] for s in todays) for k in KINDS}),
                  moves=[known[k] for k in sorted(known) if (day - dt.date.fromisoformat(known[k]["session"])).days <= LOOK_BACK],
                  faults=faults, tell=tell)
    write(root / "records" / f"{day:%Y}" / f"{day}.json", record)
    state["last_day"] = str(day)
    write(state_file, state)
    return record


def tonight(root: Path, record: dict, tell: list[dict], failed: list[str]) -> None:
    """latest.json: all that is new this evening. A second run adds to it and drops nothing."""
    path = root / "latest.json"
    before = json.loads(path.read_text()) if path.exists() else {}
    if before.get("day") == record["day"]:
        new = {(t["kind"], t["id"]) for t in tell}
        tell = [t for t in before["tell"] if (t["kind"], t["id"]) not in new] + tell
    write(path, dict(label=LABEL, day=record["day"], written_at=record["written_at"], tell=tell,
                     faults=record["faults"] + failed))


def write(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_suffix(".part")
    part.write_text(json.dumps(data, indent=1, ensure_ascii=False) + "\n")
    os.replace(part, path)


def push(root: Path) -> None:
    """Commit the records and push them to their own branch, and to no other."""
    git = lambda *a: subprocess.run(["git", "-C", str(root), *a], capture_output=True, text=True, check=True).stdout.strip()  # noqa: E731
    if git("branch", "--show-current") != BRANCH:
        raise SystemExit(f"the records folder is not on {BRANCH}, so nothing was pushed")
    git("add", "records", "state.json", "latest.json")
    if git("status", "--porcelain", "--", "records", "state.json", "latest.json"):
        git("commit", "-m", f"Move trace {json.loads((root / 'state.json').read_text())['last_day']}")
    git("push", "origin", f"HEAD:refs/heads/{BRANCH}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("what", choices=("run", "replay"))
    ap.add_argument("--root", type=Path, required=True, help="folder for records")
    ap.add_argument("--news", type=Path, required=True, help="clone of the news repo")
    ap.add_argument("--prices", type=Path, help="price folder (default: next to the records, never mkdata)")
    ap.add_argument("--first", type=dt.date.fromisoformat)
    ap.add_argument("--last", type=dt.date.fromisoformat)
    ap.add_argument("--fetch", action="store_true", help="get new prices, news and late news first")
    ap.add_argument("--push", action="store_true")
    ap.add_argument("--only-producer", default="", help="replay: keep to news files made by this producer")
    a = ap.parse_args(argv)
    global ONLY_PRODUCER
    ONLY_PRODUCER = a.only_producer
    a.root.mkdir(parents=True, exist_ok=True)
    prices = a.prices or a.root.parent / "prices"
    with (a.root.parent / ".move-trace.lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another run is still at work")
            return 0
        if a.what == "replay":
            day = a.first
            while day <= a.last:
                evening(a.root, prices, a.news, day, live=False)
                day += dt.timedelta(1)
            return 0
        clock = dt.datetime.now(NY)
        today = clock.date() if clock.time() >= RUN_AT else clock.date() - dt.timedelta(1)
        failed = []
        if a.fetch:
            failed = fetch_prices(prices, today)
            subprocess.run(["git", "-C", str(a.news), "fetch", "-q", "origin", "main"], check=False)
        state = a.root / "state.json"
        last = dt.date.fromisoformat(json.loads(state.read_text())["last_day"]) if state.exists() else today - dt.timedelta(1)
        # Days missed while the Mac slept come first; today is looked at again on a retry.
        day = min(max(last + dt.timedelta(1), today - dt.timedelta(LOOK_BACK)), today)
        tell = []
        while day <= today:
            record = evening(a.root, prices, a.news, day, live=True,
                             extra=(lambda d: later_news(a.news, d)) if a.fetch else None)
            tell += record["tell"]
            day += dt.timedelta(1)
        tonight(a.root, record, tell, failed)
        if a.push:
            push(a.root)
        print(json.dumps(dict(day=record["day"], tell=len(record["tell"]), faults=record["faults"] + failed)))
        return 1 if failed or any("no price" in f for f in record["faults"]) else 0


if __name__ == "__main__":
    sys.exit(main())

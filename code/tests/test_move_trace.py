"""The evening job on small hand-written numbers. No market data and no network."""
import csv
import datetime as dt
import json
import subprocess
import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import move_trace as mt  # noqa: E402

D = dt.date
WED = D(2026, 12, 16)


def weekdays(last, n):
    out = []
    while len(out) < n:
        if last.weekday() < 5:
            out.append(last)
        last -= dt.timedelta(1)
    return out[::-1]


def write_prices(folder, symbol, days, last_step=0.0, at=None, payouts=None, step=0.002):
    folder.mkdir(parents=True, exist_ok=True)
    price, rows = 100.0, []
    for i, d in enumerate(days):
        price *= 1 + (last_step if d == at else step * (1 if i % 2 else -1))
        rows.append([d, price, price, price, (payouts or {}).get(d, 0)])
    with (folder / mt.file_name(symbol)).open("w", newline="") as f:
        csv.writer(f).writerows([["date", "open", "close", "adj_close", "dividends"], *rows])


def story(at, headline, **more):
    return dict(published_at=at, headline=headline, source="Reuters", url="https://example.org/a", severity=0.5, **more)


def git(folder, *a):
    return subprocess.run(["git", "-C", str(folder), "-c", "user.name=t", "-c", "user.email=t@example.org", *a],
                          check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def desk(tmp_path):
    """A news clone, a price folder and a records folder."""
    remote, clone = tmp_path / "remote.git", tmp_path / "news"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(remote)], check=True)
    subprocess.run(["git", "clone", "-q", str(remote), str(clone)], check=True, capture_output=True)
    folder = clone / "data" / "2026" / "12" / "16"
    folder.mkdir(parents=True)
    (folder / "a.json").write_text(json.dumps({"metadata": {"producer": "gdelt-gkg-live"}, "events": [
        story("2026-12-16T14:00:00Z", "Oil prices plunge after ceasefire talks resume"),
        story("2026-12-16T12:00:00Z", "Tanker attacks near Hormuz stop as ceasefire holds"),
        story("2026-12-17T02:00:00Z", "Oil falls again as OPEC meets late tonight")]}))
    git(clone, "checkout", "-q", "-b", "main") if git(clone, "branch", "--show-current") != "main" else None
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "news")
    git(clone, "push", "-q", "origin", "main")
    git(clone, "fetch", "-q", "origin")
    prices = tmp_path / "prices"
    days = weekdays(WED, 90)
    for m, v in mt.CFG["markets"].items():
        every = [WED - dt.timedelta(k) for k in range(90)][::-1] if m == mt.COIN else days
        write_prices(prices, m, every)
        if v["partner"]:
            write_prices(prices, v["partner"], days)
    return types.SimpleNamespace(root=tmp_path / "work" / "rec", prices=prices, news=clone, days=days, remote=remote, tmp=tmp_path)


def go(desk, day=WED, **k):
    desk.root.mkdir(parents=True, exist_ok=True)
    return mt.evening(desk.root, desk.prices, desk.news, day, live=k.pop("live", True), **k)


def oil_falls(desk, partner=True):
    write_prices(desk.prices, "USO", desk.days, -0.08, WED)
    write_prices(desk.prices, "CL=F", desk.days, -0.08 if partner else 0.0001, WED)


def test_a_quiet_day_is_recorded_and_says_nothing(desk):
    r = go(desk)
    assert r["tell"] == [] and r["moves"] == [] and r["faults"] == []
    assert r["news"]["kinds"]["war"] == 2 and len(r["prices"]) == 9
    assert json.loads((desk.root / "records/2026/2026-12-16.json").read_text())["label"] == mt.LABEL


def test_a_big_move_is_told_once_with_marked_headlines(desk):
    oil_falls(desk)
    r = go(desk)
    (t,) = r["tell"]
    assert (t["kind"], t["name"], t["price"], t["label"]) == ("big_move", "oil", "ok", mt.LABEL)
    assert t["market_reports"][0]["headline"].startswith("Oil prices plunge") and t["market_reports"][0]["order"] == "too_late"
    assert t["other_news"][0]["order"] == "order_known"  # out before the open, and the fall came at the open
    assert go(desk)["tell"] == []


def test_news_from_after_the_run_is_not_used(desk):
    oil_falls(desk)
    assert "late tonight" not in json.dumps(go(desk))


def test_a_partner_that_stood_still_holds_the_move_back(desk):
    oil_falls(desk, partner=False)
    told = [go(desk, WED + dt.timedelta(k))["tell"] for k in range(5)]
    assert [len(t) for t in told] == [0, 0, 1, 0, 0]
    assert told[2][0]["kind"] == "price_in_doubt"


def test_a_missing_yearly_payout_holds_the_move_back(desk):
    days = weekdays(WED, 800)
    paid = {D(2025, 12, 18): 5.0, D(2024, 12, 19): 5.0}
    write_prices(desk.prices, "UUP", days, -0.03, WED, payouts=paid)
    write_prices(desk.prices, "DX-Y.NYB", days, -0.03, WED)  # even if the partner fell too
    r = go(desk)
    assert r["tell"] == [] and r["moves"][0]["price"] == "in_doubt" and "payout" in r["moves"][0]["price_note"]


def test_no_partner_price_is_said_and_not_hidden(desk):
    oil_falls(desk)
    (desk.prices / mt.file_name("CL=F")).unlink()
    assert go(desk)["tell"][0]["price"] == "unchecked"


def test_a_told_move_that_a_corrected_price_removes_is_taken_back(desk):
    oil_falls(desk)
    go(desk)
    write_prices(desk.prices, "USO", desk.days)
    r = go(desk, WED + dt.timedelta(1))
    assert [t["kind"] for t in r["tell"]] == ["withdrawn"]
    assert go(desk, WED + dt.timedelta(1))["tell"] == []


def test_a_missing_price_file_does_not_take_a_move_back(desk):
    oil_falls(desk)
    go(desk)
    (desk.prices / "USO.csv").unlink()
    r = go(desk, WED + dt.timedelta(1))
    assert r["tell"] == [] and "no prices for USO" in r["faults"]


def test_tomorrows_half_made_bitcoin_day_is_left_out(desk):
    days = [WED + dt.timedelta(1) - dt.timedelta(k) for k in range(90)][::-1]
    write_prices(desk.prices, mt.COIN, days, -0.2, days[-1])
    r = go(desk)
    assert r["tell"] == [] and r["prices"][mt.COIN]["change_pct"] < 1


def test_a_market_holiday_is_no_fault_and_a_missing_price_is(desk):
    xmas = go(desk, D(2026, 12, 25))
    assert [f for f in xmas["faults"] if "no price today" in f] == ["no price today for BTC-USD"]
    assert "no price today for SPY" in go(desk, D(2026, 12, 28))["faults"]


def test_later_hours_are_read_once_and_only_for_a_move(desk):
    asked = []

    def extra(d):
        asked.append(d)
        return {"metadata": {"producer": "x"}, "faults": [], "events": [story("2026-12-16T21:30:00Z", "Oil settles lower after ceasefire signed")]}

    go(desk, extra=extra)
    assert asked == []
    oil_falls(desk)
    r = go(desk, extra=extra)
    assert "ceasefire signed" in json.dumps(r["tell"])
    go(desk, WED + dt.timedelta(1), extra=extra)
    assert asked == [WED]


def test_a_second_run_the_same_evening_keeps_what_is_to_be_told(desk):
    oil_falls(desk)
    r = go(desk)
    mt.tonight(desk.root, r, r["tell"], [])
    r = go(desk)
    mt.tonight(desk.root, r, r["tell"], ["USO: HTTPError"])
    latest = json.loads((desk.root / "latest.json").read_text())
    assert [t["id"] for t in latest["tell"]] == ["2026-12-16/USO"] and latest["faults"] == ["USO: HTTPError"]


def test_records_go_to_their_own_branch_only(desk):
    git(desk.news, "worktree", "add", "-q", "--detach", str(desk.root))
    git(desk.root, "checkout", "-q", "--orphan", mt.BRANCH)
    git(desk.root, "rm", "-rfq", ".")
    git(desk.root, "config", "user.name", "t")
    git(desk.root, "config", "user.email", "t@example.org")
    main = git(desk.remote, "rev-parse", "main")
    r = go(desk)
    mt.tonight(desk.root, r, [], [])
    mt.push(desk.root)
    mt.push(desk.root)  # nothing new is fine
    assert git(desk.remote, "rev-parse", "main") == main
    assert "records/2026/2026-12-16.json" in git(desk.remote, "ls-tree", "-r", "--name-only", mt.BRANCH)
    git(desk.root, "checkout", "-q", "-b", "other")
    with pytest.raises(SystemExit):
        mt.push(desk.root)


def test_fetching_keeps_the_old_file_when_yahoo_fails(desk, monkeypatch):
    class Bars(list):
        def iterrows(self):
            return iter(self)

    def ticker(symbol):
        if symbol == "GLD":
            raise OSError("down")
        bars = Bars((dt.datetime.combine(d, dt.time(0)), {"Open": 1.0, "Close": 1.0, "Adj Close": 1.0, "Dividends": 0}) for d in desk.days * 2)
        return types.SimpleNamespace(history=lambda **k: bars)

    before = (desk.prices / "GLD.csv").read_text()
    monkeypatch.setitem(sys.modules, "yfinance", types.SimpleNamespace(Ticker=ticker))
    assert mt.fetch_prices(desk.prices, WED) == ["GLD: OSError"]
    assert (desk.prices / "GLD.csv").read_text() == before


def test_the_whole_evening_catches_up_missed_days(desk, monkeypatch):
    oil_falls(desk)

    class Now(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 18, 20, 31, tzinfo=mt.NY).astimezone(tz)

    monkeypatch.setattr(mt.dt, "datetime", Now)
    go(desk, D(2026, 12, 15))
    args = ["run", "--root", str(desk.root), "--news", str(desk.news), "--prices", str(desk.prices)]
    assert mt.main(args) == 1  # no prices on the 17th and 18th in this small set
    assert sorted(p.stem[-2:] for p in (desk.root / "records/2026").iterdir()) == ["15", "16", "17", "18"]
    latest = json.loads((desk.root / "latest.json").read_text())
    assert latest["day"] == "2026-12-18" and [t["id"] for t in latest["tell"]] == ["2026-12-16/USO"]


def test_the_scheduled_dates_cover_2027_once_each():
    rows = [(r["date"], r["cause"]) for r in csv.DictReader((mt.HERE / "scheduled-dates.csv").open())]
    assert len(rows) == len(set(rows)) and ("2026-12-10", "cpi") in rows
    count = {c: sum(d.startswith("2027") and k == c for d, k in rows) for c in {k for _, k in rows}}
    assert count == dict(cpi=12, jobs=12, ppi=12, fed_decision=7, fed_minutes=7, ecb_decision=8, options_expiry=12, quarter_end=4)

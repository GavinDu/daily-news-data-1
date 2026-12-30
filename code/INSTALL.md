# Installing the evening job

Everything goes in one folder, `~/projects/move-trace` (called BASE here). Do the steps in order. If one fails, stop, report it, and switch nothing on. Other jobs and clones on the computer stay untouched.

1. **Clones.** Clone this repository a second time to `BASE/news`, on `main`. Add a worktree of the branch `move-traces` at `BASE/records-branch`, with the local branch name `move-traces`.
2. **Code.** Copy `records-branch/code` to `BASE/code` and run it only from there, so a later change on GitHub can't change what runs. Read `move_trace.py` first. Compare `shasum -a 256` with `SHA256SUMS`.
3. **Python.** Use the environment of the daily news job, which holds the built finance code. Check `import reflexive.causes, yfinance, numpy, pytest`. If one is missing, install nothing and report which. If only pytest is missing, another Python on the computer that has all four is fine for step 4.
4. **Tests.** `python -m pytest code/tests`. All 16 must pass.
5. **Prices once.** From BASE:
   `python -c "import sys, datetime as d, pathlib; sys.path.insert(0, 'code'); import move_trace as m; print(m.fetch_prices(pathlib.Path('prices'), d.date.today()))"`
   It should print `[]`.
6. **Trial, nothing pushed.**
   `python code/move_trace.py replay --root trial/rec --news news --prices prices --first 2026-01-02 --last 2026-12-28`
   Compare the `tell` entries in `trial/rec/records` with `code/trial-2026.json`. Expected up to December 22: the same 26 days with a `big_move`. The dollar fund's fall of December 21 is either in doubt or gone, if Yahoo has added the payout. Report every other move whose price is `in_doubt` or `unchecked`, with its `price_note`. If a `big_move` of `trial-2026.json` is now in doubt, stop.
7. **One evening by hand, nothing pushed.**
   `python code/move_trace.py run --root live-test/rec --news news --prices prices --fetch`
   Before 8:30 PM New York time it does the day before. Read `live-test/rec/latest.json`. If there was no big move, check the late news too:
   `python -c "import sys, datetime as d, pathlib; sys.path.insert(0, 'code'); import move_trace as m; r = m.later_news(pathlib.Path('news'), d.date(2026, 12, 28)); print(len(r['events']), r['faults'])"`
8. **Switch on.** Only if all of that is fine, add a launchd job named `local.move-trace`, daily at 20:30 and 21:15. The computer must be on New York time. With full paths:
   `python BASE/code/move_trace.py run --root BASE/records-branch --news BASE/news --prices BASE/prices --fetch --push`
   Output goes to `BASE/log.txt`. Start it once through launchd. `move-traces` should have one new commit with `records/` and `latest.json`, and `main` must be unchanged.

This repository is public. The job pushes only `records/`, `state.json` and `latest.json`, and only to `move-traces`.

To stop it: `launchctl bootout gui/$(id -u)/local.move-trace`.

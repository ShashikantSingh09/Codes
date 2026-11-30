#!/usr/bin/env python3

import argparse
import csv
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

# =========================================================================== #
#  CONFIGURATION: fill these in, then just run:  python active.py
#  (Command-line arguments / environment variables still override these.)
# =========================================================================== #
ORG = ""
GITHUB_TOKEN = ""

OUTPUT_CSV = "active_committers.csv"

# List prices in USD per active committer per month (GitHub, as of Dec 2026).
# Change these if you have negotiated / enterprise pricing.
SECRET_PROTECTION_PRICE = 19
CODE_SECURITY_PRICE = 30
# =========================================================================== #


EXAMPLES = """examples:
  %(prog)s
  %(prog)s my-org
  %(prog)s my-org --all-branches --output report.csv
  %(prog)s my-org --members-only --exclude-merges
  %(prog)s my-org --api-url https://github.example.com/api/v3
"""


def log(msg):
    print(msg, file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- #
# GitHub API client
# --------------------------------------------------------------------------- #
class GitHub:
    def __init__(self, token, api_url="https://api.github.com", max_retries=6):
        self.token = token
        self.api = api_url.rstrip("/")
        self.max_retries = max_retries

    def _request(self, url):
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "active-committers-script",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"

        for attempt in range(self.max_retries):
            req = urllib.request.Request(url, headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=60) as resp:
                    return json.load(resp), resp.headers
            except urllib.error.HTTPError as e:
                body = e.read().decode("utf-8", "replace")
                # Primary / secondary rate limits
                if e.code in (403, 429) and ("rate limit" in body.lower() or e.code == 429
                                             or e.headers.get("X-RateLimit-Remaining") == "0"):
                    retry_after = e.headers.get("Retry-After")
                    reset = e.headers.get("X-RateLimit-Reset")
                    if retry_after:
                        wait = int(retry_after)
                    elif e.headers.get("X-RateLimit-Remaining") == "0" and reset:
                        wait = max(int(reset) - time.time(), 0) + 2
                    else:
                        wait = 60 * (attempt + 1)
                    log(f"  rate limited; sleeping {int(wait)}s ...")
                    time.sleep(wait)
                    continue
                if e.code in (500, 502, 503, 504):
                    time.sleep(2 ** attempt)
                    continue
                e.body = body
                raise
            except urllib.error.URLError:
                time.sleep(2 ** attempt)
        raise RuntimeError(f"Giving up after {self.max_retries} attempts: {url}")

    def paginate(self, path, params=None):
        """Yield items from a paginated list endpoint."""
        q = dict(params or {})
        q.setdefault("per_page", 100)
        url = f"{self.api}{path}?{urllib.parse.urlencode(q)}"
        while url:
            data, headers = self._request(url)
            if isinstance(data, dict):  # a few endpoints wrap lists
                data = data.get("items", [])
            yield from data
            url = None
            m = re.search(r'<([^>]+)>;\s*rel="next"', headers.get("Link", "") or "")
            if m:
                url = m.group(1)


# --------------------------------------------------------------------------- #
# Collection
# --------------------------------------------------------------------------- #
def is_private_repo(repo):
    return bool(repo.get("private")) or repo.get("visibility") in ("private", "internal")


def active_repos(gh, org, since, include_forks, include_archived):
    """Org repos pushed to since `since`, newest first (stops early)."""
    repos = []
    for r in gh.paginate(f"/orgs/{org}/repos",
                         {"type": "all", "sort": "pushed", "direction": "desc"}):
        pushed = r.get("pushed_at")
        if pushed and parse_ts(pushed) < since:
            break  # sorted by push date: everything after is older
        if r.get("archived") and not include_archived:
            continue
        if r.get("fork") and not include_forks:
            continue
        repos.append(r)
    return repos


def repo_commits(gh, org, repo, since_iso, all_branches):
    """Return (repo_name, is_private, commits) for one repo (commits deduped by SHA)."""
    name = repo["name"]
    private = is_private_repo(repo)
    seen, out = set(), []
    try:
        if all_branches:
            refs = [b["name"] for b in gh.paginate(f"/repos/{org}/{name}/branches")]
        else:
            refs = [repo.get("default_branch")]
        for ref in refs:
            params = {"since": since_iso}
            if ref:
                params["sha"] = ref
            for c in gh.paginate(f"/repos/{org}/{name}/commits", params):
                if c["sha"] in seen:
                    continue
                seen.add(c["sha"])
                out.append(c)
    except urllib.error.HTTPError as e:
        if e.code in (404, 409):  # 409 = empty repository, 404 = no access
            return name, private, []
        raise
    return name, private, out


def is_bot(commit):
    a = commit.get("author") or {}
    login = a.get("login") or ""
    email = ((commit.get("commit") or {}).get("author") or {}).get("email") or ""
    return a.get("type") == "Bot" or login.endswith("[bot]") or "[bot]@" in email


def aggregate(results, exclude_bots, exclude_merges):
    people = defaultdict(lambda: {"login": "", "name": "", "emails": set(), "commits": 0,
                                  "repos": set(), "private_repos": set(), "last_commit": ""})
    for repo_name, private, commits in results:
        for c in commits:
            if exclude_bots and is_bot(c):
                continue
            if exclude_merges and len(c.get("parents") or []) > 1:
                continue
            git_author = (c.get("commit") or {}).get("author") or {}
            gh_author = c.get("author") or {}
            login = gh_author.get("login")
            email = (git_author.get("email") or "").lower()
            key = login.lower() if login else f"email:{email}"
            p = people[key]
            p["login"] = p["login"] or login or ""
            p["name"] = p["name"] or git_author.get("name") or ""
            if email:
                p["emails"].add(email)
            p["commits"] += 1
            p["repos"].add(repo_name)
            if private:
                p["private_repos"].add(repo_name)
            date = git_author.get("date") or ""
            if date > p["last_commit"]:
                p["last_commit"] = date
    return people


# --------------------------------------------------------------------------- #
# Output
# --------------------------------------------------------------------------- #
CSV_FIELDS = ["login", "name", "emails", "commits", "repo_count", "private_repo_count",
              "billable", "last_commit", "repos"]


def rows_for(people):
    rows = []
    for p in people.values():
        n_priv = len(p["private_repos"])
        if n_priv == 0:
            billable = "no (public repos only)"
        elif p["login"]:
            billable = "yes"
        else:
            billable = "check (email not linked to a GitHub account)"
        rows.append({
            "login": p["login"],
            "name": p["name"],
            "emails": ";".join(sorted(p["emails"])),
            "commits": p["commits"],
            "repo_count": len(p["repos"]),
            "private_repo_count": n_priv,
            "billable": billable,
            "last_commit": p["last_commit"],
            "repos": ";".join(sorted(p["repos"])),
        })
    rows.sort(key=lambda r: (-r["commits"], r["login"] or r["emails"]))
    return rows


def build_summary(org, since, days, results, rows):
    billable = sum(1 for r in rows if r["billable"] == "yes")
    unlinked = sum(1 for r in rows if r["billable"].startswith("check"))
    private_repos = sum(1 for _, priv, _ in results if priv)
    public_repos = len(results) - private_repos
    sp, cs = SECRET_PROTECTION_PRICE, CODE_SECURITY_PRICE
    summary = [
        ("Organization", org),
        ("Window", f"last {days} days (since {since.date()})"),
        ("Repos scanned (private/internal)", private_repos),
        ("Repos scanned (public, free)", public_repos),
        ("Total active committers (all repos)", len(rows)),
        ("Billable active committers (private/internal repos)", billable),
        ("Unlinked emails on private repos (not counted; verify)", unlinked),
        ("", ""),
        (f"Secret Protection (${sp}/committer/month)",
         f"{billable} x ${sp} = ${billable * sp:,}/month  (${billable * sp * 12:,}/year)"),
        (f"Code Security (${cs}/committer/month)",
         f"{billable} x ${cs} = ${billable * cs:,}/month  (${billable * cs * 12:,}/year)"),
        (f"BOTH products (${sp + cs}/committer/month)",
         f"{billable} x ${sp + cs} = ${billable * (sp + cs):,}/month  "
         f"(${billable * (sp + cs) * 12:,}/year)"),
    ]
    if unlinked:
        hi = billable + unlinked
        summary.append(("Upper bound if unlinked emails are billable",
                        f"{hi} committers -> SP ${hi * sp:,}/mo, CS ${hi * cs:,}/mo, "
                        f"both ${hi * (sp + cs):,}/mo"))
    if days != 90:
        summary.append(("WARNING", "GitHub bills on a 90-day window; run with --days 90 for an accurate estimate"))
    summary.append(("Note", "Estimate only: list prices; GitHub counts by push date and its own user mapping"))
    return summary


def write_csv(path, rows, summary):
    # utf-8-sig so Excel opens names/emails with non-ASCII characters correctly
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        w.writerows(rows)
        plain = csv.writer(f)
        plain.writerow([])
        plain.writerow(["COST ESTIMATE SUMMARY"])
        for label, value in summary:
            plain.writerow([label, value])


def print_table(rows):
    cols = ["login", "name", "commits", "private_repo_count", "billable", "last_commit"]
    widths = {c: max([len(c)] + [len(str(r[c])) for r in rows]) for c in cols}
    widths["name"] = min(widths["name"], 25)
    widths["billable"] = min(widths["billable"], 22)
    line = "  ".join(c.upper().ljust(widths[c]) for c in cols)
    print(line)
    print("-" * len(line))
    for r in rows:
        print("  ".join(str(r[c])[:widths[c]].ljust(widths[c]) for c in cols))


def print_summary(summary):
    width = max(len(label) for label, _ in summary)
    print("\n" + "=" * 78)
    print("COST ESTIMATE SUMMARY")
    print("=" * 78)
    for label, value in summary:
        print(f"{label.ljust(width)}  {value}" if label else "")
    print("=" * 78)


def parse_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main():
    # Avoid crashes on Windows consoles when names contain non-ASCII characters
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="replace")
        except AttributeError:
            pass

    ap = argparse.ArgumentParser(
        description="List active committers in a GitHub org and estimate "
                    "Secret Protection / Code Security cost.",
        formatter_class=argparse.RawDescriptionHelpFormatter, epilog=EXAMPLES)
    ap.add_argument("org", nargs="?", default=ORG or None,
                    help="GitHub organization login (default: ORG set in the script)")
    window = ap.add_mutually_exclusive_group()
    window.add_argument("--days", type=int, default=90,
                        help="Look-back window in days (default 90, which matches GitHub billing)")
    window.add_argument("--since", help="Start date, YYYY-MM-DD (overrides --days)")
    ap.add_argument("--token",
                    default=GITHUB_TOKEN or os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN"),
                    help="GitHub token (default: GITHUB_TOKEN set in the script, then $GITHUB_TOKEN / $GH_TOKEN)")
    ap.add_argument("--api-url", default=os.environ.get("GITHUB_API_URL", "https://api.github.com"),
                    help="API base URL (for GitHub Enterprise Server)")
    ap.add_argument("--output", default=OUTPUT_CSV, help=f"CSV file to write (default {OUTPUT_CSV})")
    ap.add_argument("--all-branches", action="store_true",
                    help="Scan every branch, not just the default branch (slower, more accurate)")
    ap.add_argument("--include-forks", action="store_true", help="Include forked repos")
    ap.add_argument("--include-archived", action="store_true", help="Include archived repos")
    ap.add_argument("--include-bots", action="store_true", help="Keep bot accounts (dependabot etc.)")
    ap.add_argument("--exclude-merges", action="store_true", help="Ignore merge commits")
    ap.add_argument("--members-only", action="store_true",
                    help="Only report people who are current org members")
    ap.add_argument("--min-commits", type=int, default=1, help="Minimum commits to be listed (default 1)")
    ap.add_argument("--format", choices=["table", "json", "none"], default="table",
                    help="What to print to the console (CSV is always written)")
    ap.add_argument("--workers", type=int, default=8, help="Parallel repo fetches (default 8)")
    args = ap.parse_args()

    if not args.org:
        ap.error("no organization given: set ORG at the top of the script or pass it as an argument")
    if not args.token:
        log("warning: no token set; only public data, 60 requests/hour.")

    if args.since:
        since = datetime.strptime(args.since, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    else:
        since = datetime.now(timezone.utc) - timedelta(days=args.days)
    days = (datetime.now(timezone.utc) - since).days
    since_iso = since.strftime("%Y-%m-%dT%H:%M:%SZ")

    gh = GitHub(args.token, args.api_url)

    log(f"Listing repos in '{args.org}' pushed since {since_iso} ...")
    try:
        repos = active_repos(gh, args.org, since, args.include_forks, args.include_archived)
    except urllib.error.HTTPError as e:
        log(f"error: could not list repos for '{args.org}': HTTP {e.code} {getattr(e, 'body', '')[:200]}")
        sys.exit(1)
    log(f"{len(repos)} active repo(s). Fetching commits ...")

    results = []
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futs = {pool.submit(repo_commits, gh, args.org, r, since_iso, args.all_branches): r["name"]
                for r in repos}
        for i, f in enumerate(as_completed(futs), 1):
            name = futs[f]
            try:
                results.append(f.result())
            except Exception as e:  # keep going if one repo fails
                log(f"  [{i}/{len(repos)}] {name}: FAILED ({e})")
                continue
            _, priv, commits = results[-1]
            log(f"  [{i}/{len(repos)}] {name} ({'private' if priv else 'public'}): "
                f"{len(commits)} commit(s)")

    people = aggregate(results, exclude_bots=not args.include_bots,
                       exclude_merges=args.exclude_merges)

    if args.members_only:
        members = {m["login"].lower() for m in gh.paginate(f"/orgs/{args.org}/members")}
        people = {k: v for k, v in people.items() if v["login"] and v["login"].lower() in members}

    rows = [r for r in rows_for(people) if r["commits"] >= args.min_commits]
    summary = build_summary(args.org, since, days, results, rows)

    write_csv(args.output, rows, summary)

    if args.format == "json":
        json.dump({"committers": rows, "summary": dict(summary)}, sys.stdout, indent=2)
        print()
    elif args.format == "table":
        print_table(rows)
    print_summary(summary)
    log(f"\nCSV written to: {os.path.abspath(args.output)}")


if __name__ == "__main__":
    main()
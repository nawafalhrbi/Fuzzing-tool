#!/usr/bin/env python3
"""
pyfuzz_async.py - async ffuf-like fuzzer (aiohttp)
Usage:
  python3 pyfuzz_async.py -u "https://target/FUZZ" -w wordlist.txt -t 200 --rate 100 -x php,html -m GET
"""

import argparse
import asyncio
import aiohttp
import aiofiles
import json
from urllib.parse import urljoin
from aiolimiter import AsyncLimiter
import os

from colorama import Fore, Style, init
init(autoreset=True)  # Reset color after each print

# =================== Banner ===================
BANNER = f"""
{Fore.GREEN}====================
       FuzzyBee
===================={Style.RESET_ALL}
"""

# =================== Defaults ===================
DEFAULT_TIMEOUT = 10
DEFAULT_CONCURRENCY = 100

# =================== Argument Parsing ===================
def parse_args():
    p = argparse.ArgumentParser(description="pyfuzz_async - async ffuf-like fuzzer")
    p.add_argument("-u","--url", required=True, help="URL template with FUZZ or {FUZZ}")
    p.add_argument("-w","--wordlist", required=True, help="Wordlist file")
    p.add_argument("-t","--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    p.add_argument("--rate", type=int, default=0, help="Max requests per second (0 = unlimited)")
    p.add_argument("-x","--ext", default="", help="Comma-separated extensions")
    p.add_argument("-m","--method", choices=["GET","POST"], default="GET")
    p.add_argument("-p","--payload", default="", help="For POST: key1=val1;key2=FUZZ (use FUZZ token in value)")
    p.add_argument("-s","--status", default="", help="Comma-separated status codes to show; default: show non-404")
    p.add_argument("-T","--timeout", type=int, default=DEFAULT_TIMEOUT)
    p.add_argument("--proxy", default="", help="Use HTTP proxy e.g. http://127.0.0.1:8080")
    p.add_argument("-o","--output", default="results.jsonl")
    p.add_argument("--resume", action="store_true", help="Resume by skipping already-seen URLs in output")
    p.add_argument("--no-redirects", action="store_true", help="Don't follow redirects")
    return p.parse_args()

# =================== Candidate Building ===================
def build_candidates(base_template, word, exts):
    cands = []
    token = "{FUZZ}" if "{FUZZ}" in base_template else "FUZZ" if "FUZZ" in base_template else None
    if token:
        for ext in exts:
            cand_word = word if ext=="" else f"{word}.{ext}"
            cands.append(base_template.replace(token, cand_word))
    else:
        for ext in exts:
            cand = urljoin(base_template.rstrip("/") + "/", word if ext=="" else f"{word}.{ext}")
            cands.append(cand)
    return cands

# =================== Wordlist Reader ===================
async def read_wordlist(path):
    async with aiofiles.open(path, mode="r", encoding="utf-8", errors="ignore") as f:
        async for line in f:
            w = line.strip()
            if w and not w.startswith("#"):
                yield w

# =================== Status Parser ===================
def parse_status_list(s):
    if not s:
        return set()
    return set(int(x) for x in s.split(",") if x.strip())

# =================== Writer ===================
async def writer_jsonl(path, queue):
    async with aiofiles.open(path, mode="a", encoding="utf-8") as f:
        while True:
            item = await queue.get()
            if item is None:
                break
            await f.write(json.dumps(item, ensure_ascii=False) + "\n")
            queue.task_done()

# =================== Worker ===================
async def worker(session, url, method, payload_template, timeout, allow_redirects):
    try:
        if method == "GET":
            async with session.get(url, timeout=timeout, allow_redirects=allow_redirects) as resp:
                content = await resp.read()
                return {"url": url, "status": resp.status, "len": len(content)}
        else:
            data = {}
            if payload_template:
                for kv in payload_template.split(";"):
                    if "=" in kv:
                        k,v = kv.split("=",1)
                        data[k] = v.replace("FUZZ", url.split("/")[-1])
            async with session.post(url, data=data, timeout=timeout, allow_redirects=allow_redirects) as resp:
                content = await resp.read()
                return {"url": url, "status": resp.status, "len": len(content)}
    except Exception as e:
        return {"url": url, "status": None, "error": str(e)}

# =================== Colorize Line ===================
def colorize_line(status, text):
    """Return full text wrapped in color according to status."""
    if status == 200:
        color = Fore.GREEN
    elif status == 404:
        color = Fore.RED
    elif status is None:
        color = Fore.YELLOW
    else:
        color = Fore.CYAN
    return f"{color}{text}{Style.RESET_ALL}"

# =================== Main Runner ===================
async def run():
    print(BANNER, flush=True)  # Show banner at start
    args = parse_args()
    exts = [e.strip() for e in args.ext.split(",") if e.strip()] or [""]
    statuses = parse_status_list(args.status)
    limiter = AsyncLimiter(max_rate=args.rate, time_period=1) if args.rate and args.rate>0 else None
    seen = set()

    if args.resume and os.path.exists(args.output):
        async with aiofiles.open(args.output, "r", encoding="utf-8") as f:
            async for line in f:
                try:
                    j = json.loads(line)
                    seen.add(j.get("url"))
                except:
                    continue

    connector = aiohttp.TCPConnector(limit=args.concurrency, ssl=False)
    aio_timeout = aiohttp.ClientTimeout(total=args.timeout)
    proxy = args.proxy or None

    queue = asyncio.Queue()
    writer_task = asyncio.create_task(writer_jsonl(args.output, queue))
    sem = asyncio.Semaphore(args.concurrency)

    async with aiohttp.ClientSession(connector=connector, timeout=aio_timeout) as session:
        batch = []
        async for word in read_wordlist(args.wordlist):
            for candidate in build_candidates(args.url, word, exts):
                if args.resume and candidate in seen:
                    continue

                async def schedule(cand=candidate):
                    if limiter:
                        async with limiter:
                            return await worker(session, cand, args.method, args.payload, args.timeout, not args.no_redirects)
                    else:
                        return await worker(session, cand, args.method, args.payload, args.timeout, not args.no_redirects)

                batch.append(schedule())

                if len(batch) >= max(1, args.concurrency * 4):
                    results = await asyncio.gather(*batch, return_exceptions=True)
                    for r in results:
                        if isinstance(r, Exception):
                            continue
                        code = r.get("status")
                        show = False
                        if code is None:
                            show = True
                        elif args.status:
                            show = code in statuses
                        else:
                            show = (code != 404)
                        if show:
                            line = f"{r.get('status')} {r.get('len')} {r.get('url')}"
                            print(colorize_line(r.get("status"), line), flush=True)
                            await queue.put(r)
                    batch = []

        # Process remaining batch
        if batch:
            results = await asyncio.gather(*batch, return_exceptions=True)
            for r in results:
                if isinstance(r, Exception):
                    continue
                code = r.get("status")
                show = False
                if code is None:
                    show = True
                elif args.status:
                    show = code in statuses
                else:
                    show = (code != 404)
                if show:
                    line = f"{r.get('status')} {r.get('len')} {r.get('url')}"
                    print(colorize_line(r.get("status"), line), flush=True)
                    await queue.put(r)

    await queue.put(None)
    await writer_task
    print("[+] Done.", flush=True)

if __name__ == "__main__":
    asyncio.run(run())

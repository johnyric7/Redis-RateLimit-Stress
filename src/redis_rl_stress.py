import argparse, asyncio, time, statistics, random, os
from typing import List
import redis.asyncio as redis

def pct(values: List[float], p: float) -> float:
    if not values: return 0.0
    k = (len(values)-1) * p
    f = int(k)
    c = min(f+1, len(values)-1)
    if f == c: return values[f]
    return values[f] + (values[c]-values[f]) * (k - f)

async def fetch_info(r):
    info = await r.info()

    # Handle both nested ('stats' section) and flat INFO outputs
    stats  = info.get("stats")  or info
    memory = info.get("memory") or info
    cpu    = info.get("cpu")    or info

    def get(d, k, default=0):
        try:
            return d.get(k, default)
        except AttributeError:
            return default

    # totals / ops
    total_cmds = int(get(stats, "total_commands_processed", get(info, "total_commands_processed", 0)))
    ops        = int(get(stats, "instantaneous_ops_per_sec", get(info, "instantaneous_ops_per_sec", 0)))

    # memory (prefer human; fallback to bytes)
    mem_h = get(memory, "used_memory_human")
    if not mem_h:
        mem_bytes = int(get(memory, "used_memory", 0))
        mem_h = f"{mem_bytes/1048576:.2f}M"

    # cpu
    cpu_sys = float(get(cpu, "used_cpu_sys", get(info, "used_cpu_sys", 0.0)))
    cpu_usr = float(get(cpu, "used_cpu_user", get(info, "used_cpu_user", 0.0)))

    # commandstats can be nested dict OR flat "cmdstat_*" keys
    cmdstats = info.get("commandstats")
    if cmdstats is None:
        cmdstats = {}
        for k, v in info.items():
            if isinstance(k, str) and k.startswith("cmdstat_") and isinstance(v, str):
                name = k[len("cmdstat_"):]
                # v looks like: "calls=123,usec=456,usec_per_call=3.70"
                parts = {}
                for pair in v.split(","):
                    if "=" in pair:
                        a, b = pair.split("=", 1)
                        parts[a] = b
                calls = int(parts.get("calls", 0))
                cmdstats[name] = {"calls": calls}

    return total_cmds, ops, mem_h, cpu_sys, cpu_usr, cmdstats

async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=os.environ.get("REDIS_HOST", "127.0.0.1"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("REDIS_PORT", "6379")))
    ap.add_argument("--concurrency", type=int, default=256)
    ap.add_argument("--duration", type=int, default=20, help="seconds")
    ap.add_argument("--window-ms", type=int, default=1000)
    ap.add_argument("--limit", type=int, default=10)
    ap.add_argument("--burst", type=int, default=10, help="token bucket only")
    ap.add_argument("--keys", type=int, default=100, help="distinct rl subjects")
    ap.add_argument("--lua", required=True, help="path to Lua script (sliding_window.lua or token_bucket.lua)")
    args = ap.parse_args()

    r = redis.Redis(host=args.host, port=args.port, decode_responses=True, socket_timeout=2.0)
    with open(args.lua, "r") as f:
        lua_src = f.read()
    sha = await r.script_load(lua_src)

    # Warmup: loads script, primes TCP, JIT, and small datasets
    warm_ops = 2000
    warm_start = time.perf_counter()
    for i in range(warm_ops):
        now = int(time.time() * 1000)
        key = f"rl:user:{i % max(1,args.keys)}"
        argv = [now, args.window_ms, args.limit]
        if "token_bucket" in args.lua:
            argv = [now, args.window_ms, args.limit, args.burst]
        try:
            await r.evalsha(sha, 1, key, *argv)
        except Exception:
            pass
    warm_ms = (time.perf_counter() - warm_start) * 1000

    latencies: List[float] = []
    allowed = denied = errors = 0
    stop_at = time.perf_counter() + args.duration

    async def worker(idx: int):
        nonlocal allowed, denied, errors
        rnd = random.Random(idx * 1337)
        while time.perf_counter() < stop_at:
            key = f"rl:user:{rnd.randrange(args.keys)}"
            now = int(time.time() * 1000)
            argv = [now, args.window_ms, args.limit]
            if "token_bucket" in args.lua:
                argv = [now, args.window_ms, args.limit, args.burst]
            t0 = time.perf_counter()
            try:
                res = await r.evalsha(sha, 1, key, *argv)
                t1 = time.perf_counter()
                latencies.append((t1 - t0) * 1000.0)
                if int(res[0]) == 1:
                    allowed += 1
                else:
                    denied += 1
            except Exception:
                errors += 1
            await asyncio.sleep(0)  # yield

    print(f"Warmup: {warm_ms:.1f} ms. Starting test: "
          f"concurrency={args.concurrency}, duration={args.duration}s, keys={args.keys}")

    _, _, mem_before, cpu_sys_b, cpu_usr_b, _ = await fetch_info(r)
    t_start = time.perf_counter()
    await asyncio.gather(*[worker(i) for i in range(args.concurrency)])
    t_end = time.perf_counter()
    dur = t_end - t_start
    _, _, mem_after, cpu_sys_a, cpu_usr_a, cmdstats = await fetch_info(r)

    total_requests = allowed + denied + errors
    rps = total_requests / dur if dur > 0 else 0
    latencies.sort()
    avg = statistics.mean(latencies) if latencies else 0.0
    p50 = pct(latencies, 0.50)
    p95 = pct(latencies, 0.95)
    p99 = pct(latencies, 0.99)

    print("\n=== Results ===")
    print(f"Lua: {os.path.basename(args.lua)}")
    print(f"Duration: {dur:.2f}s   Concurrency: {args.concurrency}   Keys: {args.keys}")
    print(f"Total: {total_requests:,}  RPS: {rps:,.0f}")
    print(f"Allowed: {allowed:,}  Denied: {denied:,}  Errors: {errors:,}")
    print(f"Latency ms -> avg: {avg:.2f}  p50: {p50:.2f}  p95: {p95:.2f}  p99: {p99:.2f}")
    print(f"Redis mem: {mem_before} -> {mem_after}")
    print(f"CPU used (sys+usr): {(cpu_sys_a + cpu_usr_a) - (cpu_sys_b + cpu_usr_b):.2f}s")

    if "evalsha" in cmdstats:
        calls = cmdstats["evalsha"]["calls"]
        print(f"EVALSHA calls: {calls}")

if __name__ == "__main__":
    asyncio.run(main())

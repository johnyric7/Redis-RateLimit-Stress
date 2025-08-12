# Redis-RateLimiter-Stress

Load-test a single Redis node acting as a **Lua-based rate limiter**.

Features:

- **Sliding-window** limiter (accurate) and **token-bucket** limiter (usually faster).
- Async **Python** stressor with **p50/p95/p99** latency and RPS.
- One-command **Docker Compose** for Redis.
- Prints Redis stats to correlate saturation.

---

## Quick Start

```bash
# 1) Start Redis
docker compose up -d

# 2) Create a venv (optional) and install deps
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 3) Run a light test (sliding window)
python src/redis_rl_stress.py \
  --lua lua/sliding_window.lua \
  --concurrency 256 \
  --duration 20 \
  --keys 100

# 4) Try a heavier test
python src/redis_rl_stress.py \
  --lua lua/sliding_window.lua \
  --concurrency 2000 \
  --duration 30 \
  --keys 1000
```

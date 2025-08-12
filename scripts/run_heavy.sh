#!/usr/bin/env bash
set -euo pipefail
python src/redis_rl_stress.py --lua lua/sliding_window.lua --concurrency 2000 --duration 30 --keys 1000

#!/usr/bin/env bash
set -euo pipefail
python src/redis_rl_stress.py --lua lua/sliding_window.lua --concurrency 256 --duration 20 --keys 100

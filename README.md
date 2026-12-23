# Scale ShopStream: System Design in 7 Builds (Python)

**Push a small shop until it breaks. Then fix it with the patterns large systems use.**

[![course: free](https://img.shields.io/badge/course-free-16703E?style=flat-square)](https://systemdrd.com/courses/system-design-scale-shopstream-in-7-builds/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) [![systemdrd.com: ShopStream path](https://img.shields.io/badge/systemdrd.com-ShopStream_path-18181B?style=flat-square)](https://systemdrd.com/courses/system-design-scale-shopstream-in-7-builds/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design)

### [Start the free course →](https://systemdrd.com/courses/system-design-scale-shopstream-in-7-builds/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design)

Source code for the free course **[Scale ShopStream](https://systemdrd.com/courses/system-design-scale-shopstream-in-7-builds/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design)** on [systemdrd.com](https://systemdrd.com).

You take a small online-shop API, push it until it breaks, and fix it with the patterns large systems use. Every lesson has a failure you cause on purpose and a number you measure before and after.

**No `pip install`.** Plain Python 3.10+ (standard library only), SQLite and Redis.

## Lessons

| # | Lesson | What you measure | Run |
|---|---|---|---|
| 1 | [Load-test the shop until it falls over](https://systemdrd.com/lessons/day-1-load-test-the-shop-until-it-falls-over/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) | 280 req/s ceiling, p99 514 ms at 50 users | `lessons/lesson-1` |
| 2 | [Add a cache and watch latency drop](https://systemdrd.com/lessons/day-2-add-a-cache-and-watch-latency-drop/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) | 5,256 req/s; thundering herd 9–36 → 1 DB read | `lessons/lesson-2` |
| 3 | [Rate-limit checkout before bots do](https://systemdrd.com/lessons/day-3-rate-limit-checkout-before-bots-do/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) | bot 995 → 15 orders; shoppers 25 of 25 | `lessons/lesson-3` |
| 4 | [Shard orders across three databases](https://systemdrd.com/lessons/day-4-shard-orders-across-three-databases/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) | adding a shard: `hash % N` moves 74% of users, the ring 22% | `lessons/lesson-4` |
| 5 | [Replicate and read your own writes](https://systemdrd.com/lessons/day-5-replicate-and-read-your-own-writes/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) | stale reads 100/100 → 0/100 | `lessons/lesson-5` |
| 6 | [Move slow work off the request path](https://systemdrd.com/lessons/day-6-move-slow-work-off-the-request-path/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) | checkout p50 302 ms → 0.9 ms; 30/30 receipts sent once after a crash | `lessons/lesson-6` |
| 7 | [Defend your design in a 45-minute interview](https://systemdrd.com/lessons/day-7-defend-your-design-in-a-45-minute-interview/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) | end-to-end check 7/7 | `lessons/lesson-7` |

## Quick start

Requirements: Python 3.10+, Redis 6.2+ (`sudo apt install redis-server` or `brew install redis`), Linux, macOS or WSL.

```bash
cd lessons/lesson-1
bash start.sh  # writes the lesson's code into ./shopstream, runs it and measures it
bash verify.sh  # checks it works and prints your completion code
bash stop.sh
```

Each `start.sh` writes the complete code for that lesson, so you can start at any lesson. It runs its own Redis on port 6390 and the app on port 8080.

## Test every lesson

```bash
bash test_all.sh          # all 7 lessons, about 4 minutes
bash test_all.sh 1 3      # only lessons 1 and 3
```

Each lesson runs in a fresh temporary folder and must print its completion code. Logs go to `test-logs/`. Tested on Ubuntu 24.04 with Python 3.12 and 3.13 and Redis 7.0; the code also runs on Python 3.10.

## The finished system

The repository root holds the final code (lesson 7):

| File | Role |
|---|---|
| `app.py` | HTTP API (standard-library `ThreadingHTTPServer`) |
| `db.py` | products, stock, order placement (SQLite) |
| `resp.py` | a 60-line Redis client |
| `cache.py` | cache-aside with a single-flight rebuild lock |
| `ratelimit.py` | per-user token bucket (atomic Lua in Redis) |
| `ring.py`, `shards.py`, `reshard.py` | consistent hashing, sharded orders, resharding |
| `replica.py` | leader → follower changelog shipping; read-your-own-writes |
| `receipts.py`, `worker.py` | Redis Streams queue, retries, dead letters, idempotency |
| `load.py`, `herd.py`, `botdemo.py`, `stale.py`, `checkout.py`, `queue_demo.py`, `system_check.py` | experiments and checks |
| `DESIGN.md` | one-page design and trade-offs |

To run it directly: start Redis on port 6390 (`redis-server --port 6390`), then `python3 fill.py`, `python3 replica.py &`, `python3 worker.py &`, `python3 app.py &` and `python3 system_check.py`.

## Part of the free ShopStream path

This is Step 1 of a free learning path that grows the same system. See all free courses at [systemdrd.com/courses](https://systemdrd.com/courses/).

## Take the free course

The lessons explain the why behind every script here, with diagrams, a guide and a challenge. Day 1 is open to everyone; a free account opens the rest.

### [Start on systemdrd.com →](https://systemdrd.com/courses/system-design-scale-shopstream-in-7-builds/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design)

[All courses](https://systemdrd.com/courses/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design) · [Free lessons in every course](https://systemdrd.com/trial-lessons/?utm_source=github&utm_medium=readme&utm_campaign=shopstream-scale-system-design)

## Licence

MIT — see [LICENSE](LICENSE).

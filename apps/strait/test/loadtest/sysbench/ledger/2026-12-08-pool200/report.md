# System benchmark

Baseline: master. Machine: 4 vCPU. Each figure is the median of its rounds.

## Summary

| Scenario | master runs/s | master start p99 | v2-head runs/s | v2-head start p99 | v2-new runs/s | v2-new start p99 | v2-old runs/s | v2-old start p99 |
|---|---|---|---|---|---|---|---|---|
| a-http-fast-300-pool200 | 298.9 | 78.6 ms | 132.6 | 3235 ms | 159.1 | 2656 ms | 294.0 | 13002 ms |
| b-tenants-300-pool200 | 291.8 | 7004 ms | 183.9 | 87034 ms | 270.3 | 22552 ms | 281.9 | 10357 ms |
| b-tenants-pool200 | 345.8 | 109108 ms | 132.1 | 114996 ms | 110.8 | 119654 ms | 136.4 | 117391 ms |

## a-http-fast-300-pool200: HTTP jobs at 300 triggers/s with DB_MAX_CONNS=200

Rounds: master 2, v2-head 2, v2-new 2, v2-old 2.

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/nzOCVYMe9l-000090"}

- v2-head: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/rC4Pkw4RAJ-000097"}

- v2-head: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/FzUYz2ML19-000097"}

- v2-new: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/eaq936FWQJ-000107"}

- v2-new: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/HcUjJIZLNr-000105"}

- v2-old: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/wnxBvE86wW-000080"}

- v2-old: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/1GuUvzY75M-000065"}


| Metric | master | v2-head | v2-new | v2-old | Change |
|---|---|---|---|---|---|
| triggers accepted per second | 299.9 | 132.9 | 159.4 | 298.7 | **-55.7% worse** |
| runs completed per second | 298.9 | 132.6 | 159.1 | 294.0 | **-55.6% worse** |
| runs completed | 35986 | 16010 | 19210 | 35850 | **-55.5% worse** |
| error rate | 0.04 (0.00 to 0.08) | 55.53 | 46.64 | 0.42 (0.11 to 0.73) | **+137758.6% worse** |
| 429 rate | 0.04 (0.00 to 0.08) | 55.53 | 46.64 | 0.42 (0.11 to 0.73) | **+137758.6% worse** |
| trigger api p50 | 2.69 ms | 41.7 ms (1.54 to 81.8) | 108.5 ms (75.8 to 141.2) | 13.1 ms | **+1447.1% worse** |
| trigger api p99 | 17.8 ms | 2641 ms | 2247 ms | 89.2 ms | **+14776.1% worse** |
| trigger to start p50 | 37.5 ms | 566.2 ms | 487.2 ms | 7933 ms | **+1408.8% worse** |
| trigger to start p99 | 78.6 ms | 3235 ms | 2656 ms | 13002 ms | **+4016.3% worse** |
| statements per run | 43.8 | 72.1 | 78.8 | 47.8 | **+64.6% worse** |
| commits per run | 7.57 | 16.1 | 16.0 | 9.37 | **+112.4% worse** |
| WAL bytes per run | 10494 | 17564 | 20726 | 18919 | **+67.4% worse** |
| server CPU per run | 1.81 ms | 4.43 ms | 3.11 ms | 2.66 ms | **+143.9% worse** |
| Postgres CPU per run | 4.06 ms | 17.7 ms | 15.9 ms | 8.18 ms | **+336.7% worse** |
| server CPU, share of one core | 54.18 | 56.92 | 48.71 | 78.08 | +5.1% |
| Postgres CPU, share of one core | 121.25 | 230.06 | 249.86 | 240.16 | +89.7% |
| load generator CPU, share of one core | 9.92 | 10.88 | 7.95 | 10.68 | +9.7% |
| peak connections | 68.5 | 156.0 | 157.5 | 160.5 | +127.7% |
| average connections | 67.5 | 151.1 | 154.6 | 158.1 | +123.7% |
| server memory | 102.3 MB | 130.0 MB | 128.6 MB | 127.4 MB | +27.1% |
| backlog at load end | 3.00 (0.0 to 6.00) | 8.50 (4.00 to 13.0) | 5.50 (3.00 to 8.00) | 781.0 (9.00 to 1553) | **+183.3% worse** |
| completed during load per sec | 299.8 | 132.8 | 159.4 | 292.2 | **-55.7% worse** |
| drain secs after load | 0.40 (0.01 to 0.78) | 0.22 (0.03 to 0.41) | 0.28 | 1.95 (0.74 to 3.15) | -44.5% |
| finished at load end | 35982 | 16002 | 19204 | 35070 | -55.5% |
| offered per sec | 300.0 | 300.0 | 300.0 | 300.0 | +0.0% |

## b-tenants-300-pool200: 10 projects with limits at 300 triggers/s with DB_MAX_CONNS=200

Rounds: master 2, v2-head 2, v2-new 2, v2-old 2.

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/PGVjvsI60d-000091"}

- master: 1431 of 35808 accepted runs never reached the endpoint within 4m0s of the load ending
- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/HNm7iJVRVY-000082"}

- v2-head: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/2Gh1UuZCSv-000085"}

- v2-head: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/hHSK4y5BD0-000150"}

- v2-new: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/kwWeo3ONXu-000140"}

- v2-new: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/nUOXwKwKdq-000179"}

- v2-old: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/gQ7jsl4pm2-000098"}

- v2-old: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/VjZGflLN2Q-000075"}


| Metric | master | v2-head | v2-new | v2-old | Change |
|---|---|---|---|---|---|
| triggers accepted per second | 298.8 | 272.2 | 298.3 | 299.1 | -8.9% |
| runs completed per second | 291.8 | 183.9 | 270.3 | 281.9 | **-37.0% worse** |
| runs completed | 35142 | 32879 | 35800 | 35896 | -6.4% |
| runs not completed | 715.5 (0.0 to 1431) | 0.0 | 0.0 | 0.0 | -100.0% |
| error rate | 0.39 (0.26 to 0.53) | 8.67 (4.18 to 13.16) | 0.56 | 0.29 (0.20 to 0.38) | **+2097.9% worse** |
| 429 rate | 0.39 (0.26 to 0.53) | 8.67 (4.18 to 13.16) | 0.56 | 0.29 (0.20 to 0.38) | **+2097.9% worse** |
| trigger api p50 | 3.43 ms (1.66 to 5.19) | 39.6 ms (30.5 to 48.7) | 14.3 ms | 9.60 ms (6.29 to 12.9) | **+1055.8% worse** |
| trigger api p99 | 32.7 ms (9.15 to 56.2) | 2160 ms (1263 to 3057) | 330.9 ms (190.0 to 471.7) | 88.3 ms | **+6513.4% worse** |
| trigger to start p50 | 255.0 ms (44.1 to 465.8) | 30584 ms (6961 to 54208) | 6164 ms (1955 to 10373) | 603.1 ms (58.1 to 1148) | **+11895.3% worse** |
| trigger to start p99 | 7004 ms (331.6 to 13676) | 87034 ms | 22552 ms (9654 to 35450) | 10357 ms (1436 to 19279) | **+1142.7% worse** |
| statements per run | 42.4 | 60.9 | 66.7 | 55.3 | **+43.5% worse** |
| commits per run | 7.09 | 10.8 | 10.8 | 10.1 | **+52.2% worse** |
| WAL bytes per run | 11154 | 23618 | 25108 | 21978 | **+111.7% worse** |
| server CPU per run | 1.80 ms (1.32 to 2.28) | 3.68 ms | 2.62 ms | 2.53 ms | **+104.6% worse** |
| Postgres CPU per run | 4.97 ms (3.65 to 6.30) | 12.5 ms | 8.57 ms | 7.58 ms | **+150.6% worse** |
| server CPU, share of one core | 30.89 (22.62 to 39.16) | 67.60 | 69.99 | 70.86 | +118.8% |
| Postgres CPU, share of one core | 85.40 (62.63 to 108.18) | 229.03 | 228.64 | 212.01 | +168.2% |
| load generator CPU, share of one core | 7.05 | 12.22 | 10.23 | 10.45 | +73.4% |
| peak connections | 131.5 | 168.5 | 167.5 | 161.0 | +28.1% |
| average connections | 129.0 | 165.7 | 164.5 | 157.2 | +28.5% |
| server memory | 125.3 MB | 137.3 MB | 133.7 MB | 127.6 MB | +9.6% |
| backlog at load end | 734.0 (21.0 to 1447) | 12865 (9461 to 16269) | 3433 (0.0 to 6866) | 1764 (20.0 to 3509) | **+1652.7% worse** |
| completed during load per sec | 292.7 | 165.5 | 269.7 | 284.4 | **-43.4% worse** |
| drain secs after load | 0.43 (0.03 to 0.82) | 57.9 | 13.8 (0.04 to 27.6) | 7.69 (0.65 to 14.7) | **+13486.8% worse** |
| endpoint delay ms | 20.0 | 20.0 | 20.0 | 20.0 | +0.0% |
| finished at load end | 35124 | 20014 | 32366 | 34132 | -43.0% |
| max concurrency per job | 5.00 | 5.00 | 5.00 | 5.00 | +0.0% |
| never started | 715.5 (0.0 to 1431) | 0.0 | 0.0 | 0.0 | -100.0% |
| offered per sec | 300.0 | 300.0 | 300.0 | 300.0 | +0.0% |
| projects | 10.0 | 10.0 | 10.0 | 10.0 | +0.0% |

## b-tenants-pool200: Scenario b with DB_MAX_CONNS=200

Rounds: master 2, v2-head 2, v2-new 2, v2-old 2.

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/34nYEYdlwB-000227"}

- master: 7102 of 93678 accepted runs never reached the endpoint within 4m0s of the load ending
- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/xFHyRGg0eB-000151"}

- master: 4094 of 57831 accepted runs never reached the endpoint within 4m0s of the load ending
- v2-head: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/6iklYNxYS5-000100"}

- v2-head: 6356 of 36420 accepted runs never reached the endpoint within 4m0s of the load ending
- v2-head: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/PVaYHCKHQF-000166"}

- v2-new: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/w0HKHgJDwH-000099"}

- v2-new: 27485 of 53042 accepted runs never reached the endpoint within 4m0s of the load ending
- v2-new: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/UIvxs0vu1B-000172"}

- v2-new: 6083 of 33691 accepted runs never reached the endpoint within 4m0s of the load ending
- v2-old: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/D5EDUoc0op-000094"}

- v2-old: 23535 of 55225 accepted runs never reached the endpoint within 4m0s of the load ending
- v2-old: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/1d5OGPlTrP-000113"}

- v2-old: 27063 of 53878 accepted runs never reached the endpoint within 4m0s of the load ending

| Metric | master | v2-head | v2-new | v2-old | Change |
|---|---|---|---|---|---|
| triggers accepted per second | 628.5 (479.6 to 777.3) | 244.2 (188.0 to 300.5) | 358.4 (278.1 to 438.7) | 454.2 | **-61.1% worse** |
| runs completed per second | 345.8 (251.1 to 440.5) | 132.1 | 110.8 | 136.4 | **-61.8% worse** |
| runs completed | 70156 (53737 to 86576) | 26385 | 26582 | 29253 | **-62.4% worse** |
| runs not completed | 5598 (4094 to 7102) | 3178 (0.0 to 6356) | 16784 (6083 to 27485) | 25298 | -43.2% |
| error rate | 36.87 (21.93 to 51.81) | 75.36 | 63.86 | 54.54 | **+104.4% worse** |
| 429 rate | 36.87 (21.93 to 51.81) | 75.36 | 63.86 | 54.41 | **+104.4% worse** |
| trigger api p50 | 15.0 ms (4.86 to 25.1) | 16.7 ms (1.77 to 31.6) | 36.2 ms (3.04 to 69.4) | 0.58 ms (0.30 to 0.86) | +11.3% |
| trigger api p99 | 1328 ms | 2457 ms | 2566 ms | 89.5 ms | **+85.0% worse** |
| trigger to start p50 | 95099 ms | 32297 ms (21470 to 43123) | 23607 ms (11652 to 35561) | 70163 ms | -66.0% |
| trigger to start p99 | 109108 ms | 114996 ms | 119654 ms | 117391 ms | +5.4% |
| statements per run | 40.6 | 57.5 | 49.1 | 36.3 | **+41.8% worse** |
| commits per run | 5.84 | 11.2 | 9.54 | 7.07 | **+91.5% worse** |
| WAL bytes per run | 10178 | 20622 | 19672 | 19828 | **+102.6% worse** |
| server CPU per run | 2.25 ms (1.62 to 2.89) | 4.85 ms | 3.20 ms (2.18 to 4.22) | 1.71 ms | **+115.4% worse** |
| Postgres CPU per run | 6.18 ms (4.59 to 7.77) | 15.3 ms | 10.2 ms (7.15 to 13.2) | 5.24 ms | **+148.1% worse** |
| server CPU, share of one core | 42.48 | 59.13 (40.22 to 78.05) | 29.23 (19.19 to 39.28) | 15.55 | +39.2% |
| Postgres CPU, share of one core | 117.09 | 185.45 (134.58 to 236.32) | 93.20 (63.08 to 123.32) | 47.54 | +58.4% |
| load generator CPU, share of one core | 13.14 | 15.59 (11.76 to 19.42) | 8.69 (5.70 to 11.68) | 4.56 | +18.6% |
| peak connections | 203.0 | 170.0 | 167.0 | 163.0 | -16.3% |
| average connections | 201.3 | 166.2 | 152.4 | 123.4 | -17.5% |
| server memory | 172.8 MB | 151.4 MB | 143.6 MB | 129.3 MB | -12.4% |
| backlog at load end | 64298 | 16166 | 25438 | 38518 | -74.9% |
| completed during load per sec | 95.1 (37.4 to 152.7) | 110.7 (80.4 to 141.0) | 148.2 (106.1 to 190.2) | 133.5 (65.6 to 201.3) | +16.4% |
| drain secs after load | 84.8 | 80.0 (44.7 to 115.4) | 118.8 | 94.8 | -5.6% |
| endpoint delay ms | 20.0 | 20.0 | 20.0 | 20.0 | +0.0% |
| finished at load end | 11456 (4512 to 18400) | 13396 (9707 to 17086) | 17928 (12857 to 23000) | 16034 (7879 to 24188) | +16.9% |
| max concurrency per job | 5.00 | 5.00 | 5.00 | 5.00 | +0.0% |
| never started | 5598 (4094 to 7102) | 3178 (0.0 to 6356) | 16784 (6083 to 27485) | 25299 | -43.2% |
| offered per sec | 1000 | 1000 | 1000 | 1000 | +0.0% |
| projects | 10.0 | 10.0 | 10.0 | 10.0 | +0.0% |

## Findings

- a-http-fast-300-pool200: v2-head slower than master on triggers accepted per second: 132.9 against 299.9 (-55.7%)
- a-http-fast-300-pool200: v2-new slower than master on triggers accepted per second: 159.4 against 299.9 (-46.8%)
- a-http-fast-300-pool200: v2-head slower than master on runs completed per second: 132.6 against 298.9 (-55.6%)
- a-http-fast-300-pool200: v2-new slower than master on runs completed per second: 159.1 against 298.9 (-46.8%)
- a-http-fast-300-pool200: v2-head slower than master on runs completed: 16010 against 35986 (-55.5%)
- a-http-fast-300-pool200: v2-new slower than master on runs completed: 19210 against 35986 (-46.6%)
- a-http-fast-300-pool200: v2-head slower than master on error rate: 55.53 against 0.04 (+137758.6%)
- a-http-fast-300-pool200: v2-new slower than master on error rate: 46.64 against 0.04 (+115696.6%)
- a-http-fast-300-pool200: v2-old slower than master on error rate: 0.42 against 0.04 (+931.0%)
- a-http-fast-300-pool200: v2-head slower than master on 429 rate: 55.53 against 0.04 (+137758.6%)
- a-http-fast-300-pool200: v2-new slower than master on 429 rate: 46.64 against 0.04 (+115696.6%)
- a-http-fast-300-pool200: v2-old slower than master on 429 rate: 0.42 against 0.04 (+931.0%)
- a-http-fast-300-pool200: v2-head slower than master on trigger api p50: 41.7 ms against 2.69 ms (+1447.1%)
- a-http-fast-300-pool200: v2-new slower than master on trigger api p50: 108.5 ms against 2.69 ms (+3927.1%)
- a-http-fast-300-pool200: v2-old slower than master on trigger api p50: 13.1 ms against 2.69 ms (+384.9%)
- a-http-fast-300-pool200: v2-head slower than master on trigger api p99: 2641 ms against 17.8 ms (+14776.1%)
- a-http-fast-300-pool200: v2-new slower than master on trigger api p99: 2247 ms against 17.8 ms (+12558.1%)
- a-http-fast-300-pool200: v2-old slower than master on trigger api p99: 89.2 ms against 17.8 ms (+402.6%)
- a-http-fast-300-pool200: v2-head slower than master on trigger to start p50: 566.2 ms against 37.5 ms (+1408.8%)
- a-http-fast-300-pool200: v2-new slower than master on trigger to start p50: 487.2 ms against 37.5 ms (+1198.1%)
- a-http-fast-300-pool200: v2-old slower than master on trigger to start p50: 7933 ms against 37.5 ms (+21039.8%)
- a-http-fast-300-pool200: v2-head slower than master on trigger to start p99: 3235 ms against 78.6 ms (+4016.3%)
- a-http-fast-300-pool200: v2-new slower than master on trigger to start p99: 2656 ms against 78.6 ms (+3279.0%)
- a-http-fast-300-pool200: v2-old slower than master on trigger to start p99: 13002 ms against 78.6 ms (+16442.3%)
- a-http-fast-300-pool200: v2-head slower than master on statements per run: 72.1 against 43.8 (+64.6%)
- a-http-fast-300-pool200: v2-new slower than master on statements per run: 78.8 against 43.8 (+79.8%)
- a-http-fast-300-pool200: v2-head slower than master on commits per run: 16.1 against 7.57 (+112.4%)
- a-http-fast-300-pool200: v2-new slower than master on commits per run: 16.0 against 7.57 (+111.1%)
- a-http-fast-300-pool200: v2-old slower than master on commits per run: 9.37 against 7.57 (+23.7%)
- a-http-fast-300-pool200: v2-head slower than master on WAL bytes per run: 17564 against 10494 (+67.4%)
- a-http-fast-300-pool200: v2-new slower than master on WAL bytes per run: 20726 against 10494 (+97.5%)
- a-http-fast-300-pool200: v2-old slower than master on WAL bytes per run: 18919 against 10494 (+80.3%)
- a-http-fast-300-pool200: v2-head slower than master on server CPU per run: 4.43 ms against 1.81 ms (+143.9%)
- a-http-fast-300-pool200: v2-new slower than master on server CPU per run: 3.11 ms against 1.81 ms (+71.5%)
- a-http-fast-300-pool200: v2-old slower than master on server CPU per run: 2.66 ms against 1.81 ms (+46.5%)
- a-http-fast-300-pool200: v2-head slower than master on Postgres CPU per run: 17.7 ms against 4.06 ms (+336.7%)
- a-http-fast-300-pool200: v2-new slower than master on Postgres CPU per run: 15.9 ms against 4.06 ms (+290.8%)
- a-http-fast-300-pool200: v2-old slower than master on Postgres CPU per run: 8.18 ms against 4.06 ms (+101.5%)
- a-http-fast-300-pool200: v2-head slower than master on backlog at load end: 8.50 against 3.00 (+183.3%)
- a-http-fast-300-pool200: v2-new slower than master on backlog at load end: 5.50 against 3.00 (+83.3%)
- a-http-fast-300-pool200: v2-old slower than master on backlog at load end: 781.0 against 3.00 (+25933.3%)
- a-http-fast-300-pool200: v2-head slower than master on completed during load per sec: 132.8 against 299.8 (-55.7%)
- a-http-fast-300-pool200: v2-new slower than master on completed during load per sec: 159.4 against 299.8 (-46.8%)
- a-http-fast-300-pool200: v2-old slower than master on drain secs after load: 1.95 against 0.40 (+389.9%)
- b-tenants-300-pool200: v2-head slower than master on runs completed per second: 183.9 against 291.8 (-37.0%)
- b-tenants-300-pool200: v2-head slower than master on error rate: 8.67 against 0.39 (+2097.9%)
- b-tenants-300-pool200: v2-new slower than master on error rate: 0.56 against 0.39 (+41.2%)
- b-tenants-300-pool200: v2-head slower than master on 429 rate: 8.67 against 0.39 (+2097.9%)
- b-tenants-300-pool200: v2-new slower than master on 429 rate: 0.56 against 0.39 (+41.2%)
- b-tenants-300-pool200: v2-head slower than master on trigger api p50: 39.6 ms against 3.43 ms (+1055.8%)
- b-tenants-300-pool200: v2-new slower than master on trigger api p50: 14.3 ms against 3.43 ms (+318.5%)
- b-tenants-300-pool200: v2-old slower than master on trigger api p50: 9.60 ms against 3.43 ms (+180.1%)
- b-tenants-300-pool200: v2-head slower than master on trigger api p99: 2160 ms against 32.7 ms (+6513.4%)
- b-tenants-300-pool200: v2-new slower than master on trigger api p99: 330.9 ms against 32.7 ms (+913.1%)
- b-tenants-300-pool200: v2-old slower than master on trigger api p99: 88.3 ms against 32.7 ms (+170.5%)
- b-tenants-300-pool200: v2-head slower than master on trigger to start p50: 30584 ms against 255.0 ms (+11895.3%)
- b-tenants-300-pool200: v2-new slower than master on trigger to start p50: 6164 ms against 255.0 ms (+2317.5%)
- b-tenants-300-pool200: v2-old slower than master on trigger to start p50: 603.1 ms against 255.0 ms (+136.6%)
- b-tenants-300-pool200: v2-head slower than master on trigger to start p99: 87034 ms against 7004 ms (+1142.7%)
- b-tenants-300-pool200: v2-new slower than master on trigger to start p99: 22552 ms against 7004 ms (+222.0%)
- b-tenants-300-pool200: v2-old slower than master on trigger to start p99: 10357 ms against 7004 ms (+47.9%)
- b-tenants-300-pool200: v2-head slower than master on statements per run: 60.9 against 42.4 (+43.5%)
- b-tenants-300-pool200: v2-new slower than master on statements per run: 66.7 against 42.4 (+57.4%)
- b-tenants-300-pool200: v2-old slower than master on statements per run: 55.3 against 42.4 (+30.4%)
- b-tenants-300-pool200: v2-head slower than master on commits per run: 10.8 against 7.09 (+52.2%)
- b-tenants-300-pool200: v2-new slower than master on commits per run: 10.8 against 7.09 (+52.0%)
- b-tenants-300-pool200: v2-old slower than master on commits per run: 10.1 against 7.09 (+42.7%)
- b-tenants-300-pool200: v2-head slower than master on WAL bytes per run: 23618 against 11154 (+111.7%)
- b-tenants-300-pool200: v2-new slower than master on WAL bytes per run: 25108 against 11154 (+125.1%)
- b-tenants-300-pool200: v2-old slower than master on WAL bytes per run: 21978 against 11154 (+97.0%)
- b-tenants-300-pool200: v2-head slower than master on server CPU per run: 3.68 ms against 1.80 ms (+104.6%)
- b-tenants-300-pool200: v2-new slower than master on server CPU per run: 2.62 ms against 1.80 ms (+45.8%)
- b-tenants-300-pool200: v2-old slower than master on server CPU per run: 2.53 ms against 1.80 ms (+40.8%)
- b-tenants-300-pool200: v2-head slower than master on Postgres CPU per run: 12.5 ms against 4.97 ms (+150.6%)
- b-tenants-300-pool200: v2-new slower than master on Postgres CPU per run: 8.57 ms against 4.97 ms (+72.3%)
- b-tenants-300-pool200: v2-old slower than master on Postgres CPU per run: 7.58 ms against 4.97 ms (+52.4%)
- b-tenants-300-pool200: v2-head slower than master on backlog at load end: 12865 against 734.0 (+1652.7%)
- b-tenants-300-pool200: v2-new slower than master on backlog at load end: 3433 against 734.0 (+367.7%)
- b-tenants-300-pool200: v2-old slower than master on backlog at load end: 1764 against 734.0 (+140.4%)
- b-tenants-300-pool200: v2-head slower than master on completed during load per sec: 165.5 against 292.7 (-43.4%)
- b-tenants-300-pool200: v2-head slower than master on drain secs after load: 57.9 against 0.43 (+13486.8%)
- b-tenants-300-pool200: v2-new slower than master on drain secs after load: 13.8 against 0.43 (+3142.4%)
- b-tenants-300-pool200: v2-old slower than master on drain secs after load: 7.69 against 0.43 (+1704.8%)
- b-tenants-pool200: v2-head slower than master on triggers accepted per second: 244.2 against 628.5 (-61.1%)
- b-tenants-pool200: v2-new slower than master on triggers accepted per second: 358.4 against 628.5 (-43.0%)
- b-tenants-pool200: v2-old slower than master on triggers accepted per second: 454.2 against 628.5 (-27.7%)
- b-tenants-pool200: v2-head slower than master on runs completed per second: 132.1 against 345.8 (-61.8%)
- b-tenants-pool200: v2-new slower than master on runs completed per second: 110.8 against 345.8 (-67.9%)
- b-tenants-pool200: v2-old slower than master on runs completed per second: 136.4 against 345.8 (-60.5%)
- b-tenants-pool200: v2-head slower than master on runs completed: 26385 against 70156 (-62.4%)
- b-tenants-pool200: v2-new slower than master on runs completed: 26582 against 70156 (-62.1%)
- b-tenants-pool200: v2-old slower than master on runs completed: 29253 against 70156 (-58.3%)
- b-tenants-pool200: v2-new slower than master on runs not completed: 16784 against 5598 (+199.8%)
- b-tenants-pool200: v2-old slower than master on runs not completed: 25298 against 5598 (+351.9%)
- b-tenants-pool200: v2-head slower than master on error rate: 75.36 against 36.87 (+104.4%)
- b-tenants-pool200: v2-new slower than master on error rate: 63.86 against 36.87 (+73.2%)
- b-tenants-pool200: v2-old slower than master on error rate: 54.54 against 36.87 (+47.9%)
- b-tenants-pool200: v2-head slower than master on 429 rate: 75.36 against 36.87 (+104.4%)
- b-tenants-pool200: v2-new slower than master on 429 rate: 63.86 against 36.87 (+73.2%)
- b-tenants-pool200: v2-old slower than master on 429 rate: 54.41 against 36.87 (+47.6%)
- b-tenants-pool200: v2-new slower than master on trigger api p50: 36.2 ms against 15.0 ms (+141.5%)
- b-tenants-pool200: v2-head slower than master on trigger api p99: 2457 ms against 1328 ms (+85.0%)
- b-tenants-pool200: v2-new slower than master on trigger api p99: 2566 ms against 1328 ms (+93.2%)
- b-tenants-pool200: v2-head slower than master on statements per run: 57.5 against 40.6 (+41.8%)
- b-tenants-pool200: v2-new slower than master on statements per run: 49.1 against 40.6 (+21.1%)
- b-tenants-pool200: v2-head slower than master on commits per run: 11.2 against 5.84 (+91.5%)
- b-tenants-pool200: v2-new slower than master on commits per run: 9.54 against 5.84 (+63.5%)
- b-tenants-pool200: v2-old slower than master on commits per run: 7.07 against 5.84 (+21.0%)
- b-tenants-pool200: v2-head slower than master on WAL bytes per run: 20622 against 10178 (+102.6%)
- b-tenants-pool200: v2-new slower than master on WAL bytes per run: 19672 against 10178 (+93.3%)
- b-tenants-pool200: v2-old slower than master on WAL bytes per run: 19828 against 10178 (+94.8%)
- b-tenants-pool200: v2-head slower than master on server CPU per run: 4.85 ms against 2.25 ms (+115.4%)
- b-tenants-pool200: v2-new slower than master on server CPU per run: 3.20 ms against 2.25 ms (+41.9%)
- b-tenants-pool200: v2-head slower than master on Postgres CPU per run: 15.3 ms against 6.18 ms (+148.1%)
- b-tenants-pool200: v2-new slower than master on Postgres CPU per run: 10.2 ms against 6.18 ms (+65.0%)
- b-tenants-pool200: v2-new slower than master on drain secs after load: 118.8 against 84.8 (+40.2%)
- b-tenants-pool200: v2-old slower than master on drain secs after load: 94.8 against 84.8 (+11.9%)
- b-tenants-pool200: v2-new slower than master on never started: 16784 against 5598 (+199.8%)
- b-tenants-pool200: v2-old slower than master on never started: 25299 against 5598 (+351.9%)

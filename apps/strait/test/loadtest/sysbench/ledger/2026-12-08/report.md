# System benchmark

Baseline: master. Machine: 4 vCPU. Each figure is the median of its rounds.

## Summary

| Scenario | master runs/s | master start p99 | v2 runs/s | v2 start p99 |
|---|---|---|---|---|
| a-http-fast | 65.7 | 45144 ms | 124.3 | 38935 ms |
| b-tenants | 0.0 | n/a | 46.0 | 4298 ms |
| a-http-fast-100 | 100.0 | 72.2 ms | 99.9 | 75.6 ms |
| a-http-fast-300 | 243.6 | 10050 ms | 148.8 | 304.7 ms |
| a-http-fast-pool200 | 359.7 | 24717 ms | 251.6 | 73235 ms |
| b-tenants-pool200 | 404.6 | 96085 ms | 149.9 | 117825 ms |
| c-chain | 182.2 | 653.2 ms | 126.5 | 1118 ms |
| c-fanout | 121.2 | 235.3 ms | 97.5 | 269.4 ms |
| d-schedules | 0.0 | n/a | 228.3 | 43341 ms |
| e-slow | 116.3 | 26436 ms | 128.3 | 37296 ms |
| f-api | 124.5 | 46944 ms | 0.72 | 30296 ms |
| f-api-pool100 | 126.9 | 50674 ms | 46.8 | 12376 ms |
| f-api-pool200 | 123.8 | 51322 ms | 133.4 | 40281 ms |

## a-http-fast: HTTP jobs, 1,000 triggers/s for 2 minutes, fast endpoint

Rounds: master 2, v2 2.

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/xuZFbkK4Fe-000069"}

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/4RkRr4quFf-000267"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/XUY976JSeq-000024"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/3APJiiiW9R-000187"}


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 73.9 (0.0 to 147.7) | 154.4 (0.21 to 308.5) | +109.0% |
| runs completed per second | 65.7 (0.0 to 131.4) | 124.3 (0.79 to 247.8) | +89.1% |
| runs completed | 9226 (0.0 to 18451) | 18534 (25.0 to 37043) | +100.9% |
| error rate | 92.31 | 84.55 | -8.4% |
| 429 rate | 92.25 | 84.52 | -8.4% |
| trigger api p50 | 1.22 ms (0.64 to 1.80) | 0.70 ms (0.31 to 1.09) | -42.7% |
| trigger api p99 | 89.7 ms (19.9 to 159.5) | 39.7 ms (27.1 to 52.2) | -55.8% |
| trigger to start p50 | 38779 ms | 31644 ms | -18.4% |
| trigger to start p99 | 45144 ms | 38935 ms (29942 to 47927) | -13.8% |
| statements per run | 17.8 (0.0 to 35.5) | 636.6 (49.3 to 1224) | **+3485.8% worse** |
| commits per run | 2.82 (0.0 to 5.65) | 169.7 (9.44 to 330.0) | **+5910.1% worse** |
| WAL bytes per run | 6798 (0.0 to 13596) | 36255 (17669 to 54841) | **+433.3% worse** |
| server CPU per run | 2.60 ms (0.0 to 5.19) | 2012 ms (2.49 to 4022) | **+77411.3% worse** |
| Postgres CPU per run | 3.72 ms (0.0 to 7.45) | 480.3 ms (7.99 to 952.5) | **+12797.9% worse** |
| server CPU, share of one core | 85.52 (68.17 to 102.87) | 72.30 | -15.5% |
| Postgres CPU, share of one core | 51.05 (4.31 to 97.78) | 108.76 (19.66 to 197.86) | +113.1% |
| load generator CPU, share of one core | 58.64 (31.85 to 85.43) | 37.12 (12.74 to 61.49) | -36.7% |
| peak connections | 51.5 | 53.0 | +2.9% |
| average connections | 32.3 (13.5 to 51.0) | 49.6 | +53.9% |
| server memory | 105.7 MB | 97.8 MB | -7.5% |
| backlog at load end | 4574 (0.0 to 9149) | 9542 (0.0 to 19085) | **+108.6% worse** |
| completed during load per sec | 37.2 (0.0 to 74.5) | 74.9 (0.21 to 149.6) | +101.1% |
| drain secs after load | 15.5 | 14.7 (0.0 to 29.4) | -5.0% |
| finished at load end | 4651 (0.0 to 9302) | 8992 (25.0 to 17958) | +93.3% |
| offered per sec | 1000 | 1000 | +0.0% |

## b-tenants: Same load across 10 projects with concurrency limits

Rounds: master 2, v2 2.

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/et9iFDpIt0-000077"}

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/00Jo2XpZHq-000065"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/hxAiEy7Mv0-000045"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/hQRMIMyVdA-000091"}


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 0.0 | 2.59 (0.0 to 5.17) | n/a |
| runs completed per second | 0.0 | 46.0 (0.0 to 91.9) | n/a |
| runs completed | 0.0 | 320.0 (0.0 to 640.0) | n/a |
| error rate | 100.00 | 99.73 | -0.3% |
| 429 rate | 99.92 | 99.67 | -0.2% |
| trigger api p50 | 0.22 ms | 0.18 ms | -15.4% |
| trigger api p99 | 1.15 ms (0.55 to 1.75) | 2.38 ms (0.46 to 4.29) | +106.2% |
| statements per run | 0.0 | 50.0 (0.0 to 100.0) | n/a |
| commits per run | 0.0 | 12.1 (0.0 to 24.3) | n/a |
| WAL bytes per run | 0.0 | 10952 (0.0 to 21905) | n/a |
| server CPU per run | 0.0 ms | 25.5 ms (0.0 to 50.9) | n/a |
| Postgres CPU per run | 0.0 ms | 14.2 ms (0.0 to 28.3) | n/a |
| server CPU, share of one core | 21.56 | 21.03 (15.73 to 26.32) | -2.5% |
| Postgres CPU, share of one core | 1.05 | 9.25 (3.85 to 14.65) | +781.0% |
| load generator CPU, share of one core | 20.59 | 16.64 | -19.2% |
| peak connections | 51.0 | 46.5 | -8.8% |
| average connections | 26.5 | 46.2 | +74.4% |
| server memory | 88.2 MB | 88.4 MB | +0.2% |
| completed during load per sec | 0.0 | 2.59 (0.0 to 5.17) | n/a |
| endpoint delay ms | 20.0 | 20.0 | +0.0% |
| finished at load end | 0.0 | 320.0 (0.0 to 640.0) | n/a |
| max concurrency per job | 5.00 | 5.00 | +0.0% |
| offered per sec | 1000 | 1000 | +0.0% |
| projects | 10.0 | 10.0 | +0.0% |
| trigger to start p50 | n/a | 2214 ms | n/a |
| trigger to start p99 | n/a | 4298 ms | n/a |

## a-http-fast-100: HTTP jobs at 100 triggers/s, far below the ceiling

Rounds: master 3, v2 3.

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/3cFhW8Fvsa-000016"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/beQfwSlmN6-000014"}


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 100.0 | 100.0 | -0.0% |
| runs completed per second | 100.0 | 99.9 | -0.1% |
| runs completed | 12000 | 11999 | -0.0% |
| error rate | 0.00 | 0.01 (0.00 to 0.07) | n/a |
| 429 rate | 0.00 | 0.01 (0.00 to 0.07) | n/a |
| trigger api p50 | 4.37 ms | 4.18 ms (3.34 to 10.3) | -4.2% |
| trigger api p99 | 10.6 ms (6.95 to 13.6) | 16.5 ms (13.0 to 46.2) | **+56.2% worse** |
| trigger to start p50 | 39.6 ms | 40.3 ms | +1.7% |
| trigger to start p99 | 72.2 ms | 75.6 ms (72.4 to 158.2) | +4.6% |
| statements per run | 49.8 | 95.6 | **+92.1% worse** |
| commits per run | 9.18 | 19.0 | **+107.3% worse** |
| WAL bytes per run | 9573 | 19693 | **+105.7% worse** |
| server CPU per run | 3.37 ms | 5.11 ms | **+51.9% worse** |
| Postgres CPU per run | 7.83 ms | 12.4 ms | **+58.4% worse** |
| server CPU, share of one core | 33.63 | 50.77 | +51.0% |
| Postgres CPU, share of one core | 78.19 | 123.08 | +57.4% |
| load generator CPU, share of one core | 6.87 | 5.78 (4.70 to 8.00) | -15.9% |
| peak connections | 21.0 | 53.0 | +152.4% |
| average connections | 20.0 | 52.0 | +159.9% |
| server memory | 82.1 MB | 90.2 MB | +9.9% |
| backlog at load end | 0.0 (0.0 to 2.00) | 1.00 (0.0 to 4.00) | n/a |
| completed during load per sec | 100.0 | 100.0 | -0.0% |
| drain secs after load | 0.01 (0.01 to 0.79) | 0.02 (0.02 to 0.71) | **+79.7% worse** |
| finished at load end | 12000 | 11995 | -0.0% |
| offered per sec | 100.0 | 100.0 | +0.0% |

## a-http-fast-300: HTTP jobs at 300 triggers/s, below the ceiling

Rounds: master 2, v2 2.

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/35XUjNKCjn-000055"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/CiuWGQd883-000017"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/mrxa495KCR-000024"}


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 243.2 (186.3 to 300.0) | 149.9 (0.0 to 299.8) | **-38.4% worse** |
| runs completed per second | 243.6 (189.1 to 298.1) | 148.8 (0.0 to 297.6) | **-38.9% worse** |
| runs completed | 29420 (22839 to 36000) | 17988 (0.0 to 35976) | **-38.9% worse** |
| error rate | 18.28 (0.00 to 36.56) | 50.03 (0.07 to 100.00) | **+173.7% worse** |
| 429 rate | 18.28 (0.00 to 36.56) | 49.94 (0.07 to 99.81) | **+173.2% worse** |
| trigger api p50 | 10.1 ms (2.10 to 18.0) | 3.02 ms (0.82 to 5.22) | -70.0% |
| trigger api p99 | 523.0 ms (13.4 to 1033) | 12.1 ms (3.68 to 20.6) | -97.7% |
| trigger to start p50 | 3504 ms (35.4 to 6972) | 46.9 ms | -98.7% |
| trigger to start p99 | 10050 ms (70.4 to 20029) | 304.7 ms | -97.0% |
| statements per run | 39.4 | 31.9 (0.0 to 63.8) | -19.1% |
| commits per run | 6.70 | 5.83 (0.0 to 11.7) | -13.0% |
| WAL bytes per run | 9862 (7768 to 11955) | 9068 (0.0 to 18136) | -8.0% |
| server CPU per run | 2.81 ms (1.52 to 4.11) | 1.16 ms (0.0 to 2.31) | -58.9% |
| Postgres CPU per run | 6.77 ms (4.37 to 9.17) | 3.15 ms (0.0 to 6.30) | -53.5% |
| server CPU, share of one core | 60.87 (45.37 to 76.38) | 47.27 (25.81 to 68.73) | -22.3% |
| Postgres CPU, share of one core | 150.44 | 99.96 (12.78 to 187.14) | -33.6% |
| load generator CPU, share of one core | 13.05 (8.20 to 17.91) | 13.58 (8.05 to 19.12) | +4.0% |
| peak connections | 48.5 | 47.0 | -3.1% |
| average connections | 47.5 | 46.5 | -2.1% |
| server memory | 104.7 MB | 88.4 MB | -15.5% |
| backlog at load end | 4.50 (0.0 to 9.00) | 4.00 (0.0 to 8.00) | -11.1% |
| completed during load per sec | 243.1 (186.3 to 299.9) | 149.9 (0.0 to 299.7) | **-38.4% worse** |
| drain secs after load | 0.37 (0.0 to 0.74) | 0.87 | **+135.6% worse** |
| finished at load end | 29415 (22839 to 35991) | 17984 (0.0 to 35968) | -38.9% |
| offered per sec | 300.0 | 300.0 | +0.0% |

## a-http-fast-pool200: Scenario a with DB_MAX_CONNS=200

Rounds: master 2, v2 2.

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/taBqm2fpM2-000198"}

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/wDRRN4w2Rl-000247"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/I97krVimI9-000086"}

- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/hKJcOJnRDD-000127"}


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 375.6 (299.0 to 452.3) | 383.2 | +2.0% |
| runs completed per second | 359.7 (269.0 to 450.4) | 251.6 | **-30.0% worse** |
| runs completed | 45834 | 46012 | +0.4% |
| error rate | 61.81 | 61.66 | -0.2% |
| 429 rate | 61.81 | 61.63 | -0.3% |
| trigger api p50 | 8.59 ms (1.22 to 16.0) | 1.19 ms (0.42 to 1.96) | -86.1% |
| trigger api p99 | 1106 ms (450.6 to 1761) | 193.8 ms (142.9 to 244.8) | -82.5% |
| trigger to start p50 | 12900 ms (1161 to 24640) | 68200 ms (29018 to 107381) | **+428.7% worse** |
| trigger to start p99 | 24717 ms (3847 to 45588) | 73235 ms (35327 to 111144) | **+196.3% worse** |
| statements per run | 40.4 | 47.5 | **+17.5% worse** |
| commits per run | 6.91 | 9.30 | **+34.6% worse** |
| WAL bytes per run | 9625 | 20556 | **+113.6% worse** |
| server CPU per run | 2.29 ms (1.72 to 2.86) | 2.96 ms (2.33 to 3.60) | **+29.7% worse** |
| Postgres CPU per run | 5.36 ms (3.99 to 6.74) | 8.57 ms (6.50 to 10.6) | **+59.8% worse** |
| server CPU, share of one core | 76.92 | 71.86 | -6.6% |
| Postgres CPU, share of one core | 180.14 | 206.74 | +14.8% |
| load generator CPU, share of one core | 16.27 | 14.28 | -12.3% |
| peak connections | 201.5 | 164.0 | -18.6% |
| average connections | 199.3 | 154.6 | -22.4% |
| server memory | 162.3 MB | 132.2 MB | -18.5% |
| backlog at load end | 3096 (362.0 to 5830) | 30126 (16786 to 43465) | **+873.0% worse** |
| completed during load per sec | 350.8 (252.2 to 449.3) | 132.3 (41.1 to 223.6) | **-62.3% worse** |
| drain secs after load | 7.20 (0.51 to 13.9) | 69.5 (28.8 to 110.1) | **+865.5% worse** |
| finished at load end | 42738 (31473 to 54002) | 15886 (4932 to 26841) | -62.8% |
| offered per sec | 1000 | 1000 | +0.0% |

## b-tenants-pool200: Scenario b with DB_MAX_CONNS=200

Rounds: master 2, v2 2.

- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/PtFIn802uP-000287"}

- master: 19213 of 115455 accepted runs never reached the endpoint within 4m0s of the load ending
- master: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/WsLL8p97Ck-000199"}

- master: 4139 of 63975 accepted runs never reached the endpoint within 4m0s of the load ending
- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/Ip1XJiFz4p-000107"}

- v2: 57069 of 81406 accepted runs never reached the endpoint within 4m0s of the load ending
- v2: first refusal: 429 {"error":{"code":"rate_limited","message":"database admission control throttled","details":["retry_after_seconds=1"]},"request_id":"box-node-a882d9b10204d882/nklXlayn9y-000149"}

- v2: 14719 of 54203 accepted runs never reached the endpoint within 4m0s of the load ending

| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 743.9 (530.0 to 957.8) | 564.9 (451.6 to 678.3) | **-24.1% worse** |
| runs completed per second | 404.6 (286.3 to 523.0) | 149.9 | **-62.9% worse** |
| runs completed | 78039 (59836 to 96242) | 31910 (24337 to 39484) | **-59.1% worse** |
| runs not completed | 11676 (4139 to 19213) | 35894 (14719 to 57069) | **+207.4% worse** |
| error rate | 25.24 (3.79 to 46.69) | 43.50 (32.16 to 54.83) | **+72.3% worse** |
| 429 rate | 25.24 (3.79 to 46.69) | 43.43 (32.10 to 54.77) | **+72.1% worse** |
| trigger api p50 | 15.7 ms (11.4 to 20.0) | 6.47 ms (1.87 to 11.1) | -58.8% |
| trigger api p99 | 992.9 ms (586.6 to 1399) | 129.6 ms (90.2 to 169.1) | -86.9% |
| trigger to start p50 | 86901 ms (66788 to 107014) | 66366 ms (28936 to 103796) | -23.6% |
| trigger to start p99 | 96085 ms (74691 to 117479) | 117825 ms | **+22.6% worse** |
| statements per run | 40.9 | 35.8 (26.9 to 44.7) | -12.4% |
| commits per run | 5.82 | 6.76 (5.07 to 8.45) | **+16.1% worse** |
| WAL bytes per run | 10700 | 17959 | **+67.8% worse** |
| server CPU per run | 1.82 ms (1.13 to 2.50) | 2.21 ms (1.26 to 3.16) | **+21.4% worse** |
| Postgres CPU per run | 5.90 ms (4.39 to 7.41) | 6.22 ms (3.72 to 8.72) | +5.4% |
| server CPU, share of one core | 33.07 (21.75 to 44.39) | 22.80 (17.08 to 28.51) | -31.1% |
| Postgres CPU, share of one core | 107.81 (84.34 to 131.27) | 64.55 (50.42 to 78.69) | -40.1% |
| load generator CPU, share of one core | 10.61 (6.53 to 14.69) | 6.78 (4.81 to 8.74) | -36.1% |
| peak connections | 203.5 | 164.5 | -19.2% |
| average connections | 183.6 | 133.4 | -27.3% |
| server memory | 124.2 MB (85.2 to 163.2) | 127.4 MB | +2.6% |
| backlog at load end | 67812 | 55733 | -17.8% |
| completed during load per sec | 181.7 (36.2 to 327.2) | 100.6 (59.2 to 142.0) | **-44.6% worse** |
| drain secs after load | 75.9 | 89.9 (59.9 to 119.8) | **+18.4% worse** |
| endpoint delay ms | 20.0 | 20.0 | +0.0% |
| finished at load end | 21904 (4366 to 39441) | 12072 (7104 to 17039) | -44.9% |
| max concurrency per job | 5.00 | 5.00 | +0.0% |
| never started | 11676 (4139 to 19213) | 35894 (14719 to 57069) | **+207.4% worse** |
| offered per sec | 1000 | 1000 | +0.0% |
| projects | 10.0 | 10.0 | +0.0% |

## c-chain: 50-step workflow chain

Rounds: master 3, v2 3.


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 52.2 (29.9 to 63.0) | 21.6 | **-58.6% worse** |
| runs completed per second | 182.2 | 126.5 | **-30.6% worse** |
| runs completed | 1500 | 1500 | +0.0% |
| chain total p50 | 7191 ms | 10389 ms | **+44.5% worse** |
| chain total p99 | 8234 ms | 11859 ms | **+44.0% worse** |
| completion to next step p50 | 155.1 ms | 210.6 ms | **+35.8% worse** |
| completion to next step p99 | 261.2 ms (259.1 to 391.4) | 452.7 ms (325.2 to 531.5) | **+73.3% worse** |
| trigger to start p50 | 144.0 ms (138.5 to 306.0) | 282.4 ms | **+96.1% worse** |
| trigger to start p99 | 653.2 ms (497.0 to 1035) | 1118 ms | **+71.2% worse** |
| statements per run | 61.0 | 112.6 | **+84.7% worse** |
| commits per run | 23.9 | 34.0 | **+42.5% worse** |
| WAL bytes per run | 10671 | 25646 | **+140.3% worse** |
| server CPU per run | 2.49 ms | 4.36 ms | **+75.3% worse** |
| Postgres CPU per run | 6.28 ms | 12.9 ms | **+105.2% worse** |
| server CPU, share of one core | 43.02 | 47.39 | +10.2% |
| Postgres CPU, share of one core | 109.62 | 148.07 | +35.1% |
| load generator CPU, share of one core | 1.61 | 1.29 | -20.2% |
| peak connections | 32.0 | 53.0 | +65.6% |
| average connections | 31.9 | 52.9 | +65.9% |
| server memory | 93.3 MB | 89.7 MB | -3.9% |
| steps per chain | 50.0 | 50.0 | +0.0% |

## c-fanout: 1,000-wide workflow fan-out

Rounds: master 3, v2 3.


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 0.0 | 0.0 | 0.0% |
| runs completed per second | 121.2 | 97.5 (57.9 to 104.3) | **-19.5% worse** |
| runs completed | 3000 | 3000 | +0.0% |
| child start spread p50 | 7356 ms | 9160 ms (8172 to 12368) | **+24.5% worse** |
| child start spread p99 | 7624 ms | 9540 ms | **+25.1% worse** |
| fan out total p50 | 8260 ms | 9778 ms (9456 to 18509) | **+18.4% worse** |
| fan out total p99 | 8482 ms | 10668 ms (9815 to 23711) | **+25.8% worse** |
| last child to join p50 | 89.8 ms (70.7 to 119.4) | 63.9 ms | -28.9% |
| last child to join p99 | 111.2 ms (95.2 to 151.1) | 168.3 ms (144.5 to 1001) | **+51.3% worse** |
| root to first child p50 | 873.8 ms | 789.7 ms (299.9 to 5900) | -9.6% |
| root to first child p99 | 947.2 ms | 821.9 ms (765.9 to 10551) | -13.2% |
| trigger to start p50 | 150.6 ms | 237.0 ms | **+57.3% worse** |
| trigger to start p99 | 235.3 ms (158.9 to 267.7) | 269.4 ms | **+14.5% worse** |
| statements per run | 79.9 | 117.1 | **+46.5% worse** |
| commits per run | 24.3 | 29.8 | **+22.7% worse** |
| WAL bytes per run | 20779 | 32080 | **+54.4% worse** |
| server CPU per run | 7.42 ms | 8.76 ms | **+18.1% worse** |
| Postgres CPU per run | 8.64 ms | 13.8 ms (12.0 to 23.1) | **+60.1% worse** |
| server CPU, share of one core | 89.03 | 83.91 | -5.7% |
| Postgres CPU, share of one core | 103.41 | 132.49 | +28.1% |
| load generator CPU, share of one core | 1.31 | 1.06 | -19.5% |
| peak connections | 47.0 | 39.0 | -17.0% |
| average connections | 46.4 | 39.0 | -16.0% |
| server memory | 139.3 MB | 114.9 MB | -17.5% |
| steps per run | 1000 | 1000 | +0.0% |

## d-schedules: 10,000 schedules due at once

Rounds: master 2, v2 2.

- master: the scheduler stopped starting runs with 10000 of 10000 schedules still unstarted for 1m0s

| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 0.0 | 228.3 | n/a |
| runs completed per second | 0.0 | 228.3 | n/a |
| runs completed | 0.0 | 10000 | n/a |
| runs not completed | 10000 | 0.0 | -100.0% |
| statements per run | 4.20 | 44.3 | **+953.7% worse** |
| commits per run | 1.09 | 11.4 | **+950.1% worse** |
| WAL bytes per run | 590.8 | 17165 | **+2805.6% worse** |
| server CPU per run | 0.17 ms | 2.95 ms | **+1645.3% worse** |
| Postgres CPU per run | 0.25 ms (0.18 to 0.32) | 11.3 ms | **+4422.3% worse** |
| server CPU, share of one core | 1.30 | 54.51 | +4105.2% |
| Postgres CPU, share of one core | 1.91 (1.38 to 2.45) | 209.17 | +10828.9% |
| load generator CPU, share of one core | 0.43 | 3.16 | +641.8% |
| peak connections | 52.0 | 52.0 | +0.0% |
| average connections | 49.7 | 49.9 | +0.6% |
| server memory | 209.6 MB | 97.6 MB | -53.4% |
| create secs | 1.41 | 4.25 | +200.7% |
| never started | 10000 | 0.0 | -100.0% |
| schedules | 10000 | 10000 | +0.0% |
| stalled | 1.00 | n/a | n/a |
| due to start p50 | n/a | 20092 ms | n/a |
| due to start p99 | n/a | 43341 ms | n/a |

## e-slow: Slow endpoint (2 s) holding slots while others run

Rounds: master 2, v2 2.


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 167.1 (88.3 to 245.8) | 202.9 | +21.5% |
| runs completed per second | 116.3 (57.7 to 175.0) | 128.3 | +10.3% |
| runs completed | 10028 (5307 to 14749) | 12182 | +21.5% |
| error rate | 33.15 (1.67 to 64.62) | 18.79 (9.53 to 28.04) | -43.3% |
| 429 rate | 32.98 (1.67 to 64.29) | 18.79 (9.53 to 28.04) | -43.0% |
| fast trigger to start p50 | 24572 ms (19499 to 29646) | 23302 ms (17519 to 29085) | -5.2% |
| fast trigger to start p99 | 26436 ms | 37295 ms | **+41.1% worse** |
| slow trigger to answer p50 | 26575 ms | 25773 ms (20225 to 31321) | -3.0% |
| slow trigger to answer p99 | 28444 ms | 39302 ms | **+38.2% worse** |
| slow trigger to start p50 | 24574 ms (19506 to 29643) | 23772 ms (18224 to 29319) | -3.3% |
| slow trigger to start p99 | 26443 ms | 37301 ms | **+41.1% worse** |
| trigger to start p50 | 24573 ms (19502 to 29645) | 23432 ms (17741 to 29124) | -4.6% |
| trigger to start p99 | 26436 ms | 37296 ms | **+41.1% worse** |
| statements per run | 35.8 | 53.6 | **+49.8% worse** |
| commits per run | 6.03 | 11.0 | **+81.9% worse** |
| WAL bytes per run | 9236 | 20127 | **+117.9% worse** |
| server CPU per run | 7.15 ms (3.15 to 11.1) | 5.66 ms | -20.8% |
| Postgres CPU per run | 14.8 ms (9.40 to 20.2) | 16.7 ms | **+12.9% worse** |
| server CPU, share of one core | 59.41 | 72.22 | +21.6% |
| Postgres CPU, share of one core | 139.76 | 212.08 | +51.7% |
| load generator CPU, share of one core | 18.22 (11.10 to 25.33) | 11.65 | -36.0% |
| peak connections | 52.0 | 54.0 | +3.8% |
| average connections | 51.3 | 52.2 | +1.8% |
| server memory | 107.4 MB | 103.1 MB | -4.0% |
| backlog at load end | 5112 | 5427 | +6.2% |
| completed during load per sec | 81.9 (10.8 to 153.0) | 112.5 | +37.3% |
| drain secs after load | 28.1 | 34.6 | **+23.2% worse** |
| fast per sec | 200.0 | 200.0 | +0.0% |
| finished at load end | 4916 (649.0 to 9183) | 6755 | +37.4% |
| peak inflight at endpoint | 98.5 | 100.0 | +1.5% |
| slow endpoint ms | 2000 | 2000 | +0.0% |
| slow per sec | 50.0 | 50.0 | +0.0% |

## f-api: 200 concurrent API clients mixing reads and triggers

Rounds: master 2, v2 2.


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 150.2 | 0.12 | **-99.9% worse** |
| runs completed per second | 124.5 | 0.72 | **-99.4% worse** |
| runs completed | 9028 | 22.0 | **-99.8% worse** |
| error rate | 34.22 | 99.25 | **+190.0% worse** |
| 429 rate | 25.43 | 98.98 | **+289.3% worse** |
| api get job p50 | 8.95 ms (7.14 to 10.8) | 100.7 ms (74.9 to 126.5) | **+1024.5% worse** |
| api get job p99 | 64.7 ms | 176.2 ms (112.0 to 240.4) | **+172.4% worse** |
| api get run p50 | 7.66 ms (6.04 to 9.27) | 58.4 ms (27.8 to 89.0) | **+662.8% worse** |
| api get run p99 | 89.9 ms (59.5 to 120.3) | 111.1 ms | **+23.6% worse** |
| api list jobs p50 | 11.0 ms (8.70 to 13.3) | 94.3 ms | **+759.4% worse** |
| api list jobs p99 | 80.1 ms | 164.2 ms (110.8 to 217.5) | **+104.8% worse** |
| api list runs p50 | 234.5 ms | 84.2 ms | -64.1% |
| api list runs p99 | 949.5 ms | 165.2 ms (107.0 to 223.3) | -82.6% |
| api trigger p50 | 44.7 ms | 30128 ms | **+67226.8% worse** |
| api trigger p99 | 207.3 ms | 30152 ms | **+14443.7% worse** |
| trigger to start p50 | 30213 ms | 30269 ms | +0.2% |
| trigger to start p99 | 46944 ms | 30296 ms | -35.5% |
| statements per run | 45.1 | 2212 | **+4805.1% worse** |
| commits per run | 8.40 | 711.4 | **+8370.6% worse** |
| WAL bytes per run | 8518 | 322199 | **+3682.6% worse** |
| server CPU per run | 5.52 ms | 1258 ms (647.1 to 1869) | **+22678.4% worse** |
| Postgres CPU per run | 19.6 ms | 1290 ms (936.4 to 1644) | **+6496.3% worse** |
| server CPU, share of one core | 68.39 | 14.62 (7.53 to 21.70) | -78.6% |
| Postgres CPU, share of one core | 242.48 | 14.99 (10.89 to 19.10) | -93.8% |
| load generator CPU, share of one core | 15.53 | 5.78 (2.79 to 8.76) | -62.8% |
| peak connections | 52.0 | 49.0 | -5.8% |
| average connections | 45.8 | 49.0 | +6.9% |
| server memory | 96.6 MB | 93.5 MB | -3.2% |
| backlog at load end | 6732 | 0.0 | -100.0% |
| clients | 200.0 | 200.0 | +0.0% |
| completed during load per sec | 38.0 (29.4 to 46.6) | 0.37 | **-99.0% worse** |
| drain secs after load | 12.4 (8.05 to 16.8) | 0.0 | -100.0% |
| failed requests | 13546 | 10934 | -19.3% |
| finished at load end | 2280 (1767 to 2794) | 22.0 | -99.0% |
| goodput per sec | 435.5 | 1.38 (1.08 to 1.68) | **-99.7% worse** |
| peak inflight at endpoint | 10.0 (8.00 to 12.0) | 1.00 | -90.0% |
| requests per sec | 661.2 | 183.6 | -72.2% |
| trigger share pct | 30.0 | 30.0 | +0.0% |

## f-api-pool100: Same, with DB_MAX_CONNS=100

Rounds: master 2, v2 2.


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 162.0 (121.8 to 202.2) | 52.9 (31.2 to 74.6) | **-67.4% worse** |
| runs completed per second | 126.9 | 46.8 (30.9 to 62.7) | **-63.1% worse** |
| runs completed | 9740 (7328 to 12151) | 3192 (1889 to 4494) | **-67.2% worse** |
| error rate | 30.28 | 55.95 | **+84.8% worse** |
| 429 rate | 20.71 (16.29 to 25.13) | 49.68 | **+139.9% worse** |
| api get job p50 | 12.4 ms (6.96 to 17.9) | 21.4 ms (14.1 to 28.7) | **+71.7% worse** |
| api get job p99 | 113.7 ms (62.4 to 165.0) | 271.2 ms (131.8 to 410.7) | **+138.6% worse** |
| api get run p50 | 9.26 ms (5.53 to 13.0) | 16.1 ms (9.10 to 23.1) | **+74.1% worse** |
| api get run p99 | 118.5 ms (54.3 to 182.8) | 244.7 ms (102.1 to 387.4) | **+106.5% worse** |
| api list jobs p50 | 15.5 ms (9.31 to 21.7) | 25.1 ms (16.1 to 34.1) | **+62.0% worse** |
| api list jobs p99 | 146.9 ms (92.1 to 201.7) | 284.4 ms (161.7 to 407.1) | **+93.6% worse** |
| api list runs p50 | 472.4 ms | 28.2 ms (17.9 to 38.6) | -94.0% |
| api list runs p99 | 1801 ms (1411 to 2191) | 291.4 ms (158.1 to 424.7) | -83.8% |
| api trigger p50 | 84.9 ms (57.3 to 112.4) | 126.8 ms (84.8 to 168.9) | **+49.4% worse** |
| api trigger p99 | 418.5 ms (289.5 to 547.5) | 676.6 ms (385.7 to 967.5) | **+61.7% worse** |
| trigger to start p50 | 33662 ms | 9508 ms (7007 to 12008) | -71.8% |
| trigger to start p99 | 50674 ms | 12376 ms (9229 to 15524) | -75.6% |
| statements per run | 44.5 | 56.0 | **+25.9% worse** |
| commits per run | 8.62 | 14.6 | **+69.6% worse** |
| WAL bytes per run | 9942 | 20761 | **+108.8% worse** |
| server CPU per run | 5.11 ms (3.80 to 6.41) | 15.1 ms (9.11 to 21.2) | **+196.5% worse** |
| Postgres CPU per run | 21.1 ms | 31.3 ms (20.2 to 42.4) | **+48.5% worse** |
| server CPU, share of one core | 61.51 | 60.61 | -1.5% |
| Postgres CPU, share of one core | 257.61 | 127.37 | -50.6% |
| load generator CPU, share of one core | 13.58 | 13.49 (10.58 to 16.40) | -0.7% |
| peak connections | 101.5 | 92.0 | -9.4% |
| average connections | 86.9 | 83.9 | -3.4% |
| server memory | 104.2 MB | 113.7 MB | +9.2% |
| backlog at load end | 7798 (5036 to 10560) | 1150 (19.0 to 2282) | -85.2% |
| clients | 200.0 | 200.0 | +0.0% |
| completed during load per sec | 32.1 | 33.7 | +5.1% |
| drain secs after load | 15.8 (10.9 to 20.7) | 6.41 (1.14 to 11.7) | -59.5% |
| failed requests | 11948 | 11462 | -4.1% |
| finished at load end | 1925 | 2024 | +5.1% |
| goodput per sec | 475.4 (357.2 to 593.6) | 161.1 (100.2 to 221.9) | **-66.1% worse** |
| peak inflight at endpoint | 13.0 (4.00 to 22.0) | 6.00 (2.00 to 10.0) | -53.8% |
| requests per sec | 674.5 | 352.1 | -47.8% |
| trigger share pct | 30.0 | 30.0 | +0.0% |

## f-api-pool200: Same, with DB_MAX_CONNS=200

Rounds: master 2, v2 2.


| Metric | master | v2 | Change |
|---|---|---|---|
| triggers accepted per second | 151.6 | 206.6 (92.9 to 320.4) | +36.3% |
| runs completed per second | 123.8 | 133.4 (62.3 to 204.5) | +7.8% |
| runs completed | 9114 | 12420 (5588 to 19251) | +36.3% |
| error rate | 24.36 | 31.53 (23.21 to 39.85) | **+29.4% worse** |
| 429 rate | 13.64 | 22.23 (12.95 to 31.52) | **+63.0% worse** |
| api get job p50 | 19.7 ms | 26.2 ms (10.6 to 41.8) | **+32.7% worse** |
| api get job p99 | 143.0 ms | 242.3 ms (77.9 to 406.7) | **+69.5% worse** |
| api get run p50 | 12.7 ms | 18.7 ms (5.13 to 32.4) | **+47.4% worse** |
| api get run p99 | 104.2 ms | 241.3 ms (70.7 to 411.9) | **+131.5% worse** |
| api list jobs p50 | 24.1 ms | 30.6 ms (12.5 to 48.7) | **+27.1% worse** |
| api list jobs p99 | 172.2 ms (135.3 to 209.1) | 251.4 ms (81.8 to 421.1) | **+46.0% worse** |
| api list runs p50 | 705.7 ms | 34.0 ms (13.8 to 54.3) | -95.2% |
| api list runs p99 | 2935 ms | 254.0 ms (88.4 to 419.6) | -91.3% |
| api trigger p50 | 240.3 ms | 181.9 ms (81.3 to 282.5) | -24.3% |
| api trigger p99 | 864.3 ms | 734.2 ms (327.5 to 1141) | -15.1% |
| trigger to start p50 | 33395 ms | 35061 ms | +5.0% |
| trigger to start p99 | 51322 ms | 40281 ms | -21.5% |
| statements per run | 42.7 | 48.5 | **+13.4% worse** |
| commits per run | 8.12 | 12.1 | **+49.0% worse** |
| WAL bytes per run | 11863 (7563 to 16163) | 18297 | **+54.2% worse** |
| server CPU per run | 5.24 ms | 9.62 ms (4.62 to 14.6) | **+83.7% worse** |
| Postgres CPU per run | 21.7 ms | 22.8 ms (10.8 to 34.9) | +5.5% |
| server CPU, share of one core | 64.28 | 92.30 | +43.6% |
| Postgres CPU, share of one core | 266.04 | 218.19 | -18.0% |
| load generator CPU, share of one core | 13.30 | 16.26 | +22.3% |
| peak connections | 201.5 | 162.0 | -19.6% |
| average connections | 172.9 | 151.0 | -12.7% |
| server memory | 116.1 MB | 138.5 MB | +19.4% |
| backlog at load end | 7747 | 9002 (3124 to 14881) | **+16.2% worse** |
| clients | 200.0 | 200.0 | +0.0% |
| completed during load per sec | 22.5 (15.5 to 29.5) | 56.6 (40.8 to 72.5) | +151.8% |
| drain secs after load | 13.6 | 31.9 | **+134.8% worse** |
| failed requests | 8769 | 14126 (11213 to 17038) | **+61.1% worse** |
| finished at load end | 1350 (930.0 to 1769) | 3398 (2448 to 4348) | +151.8% |
| goodput per sec | 455.2 | 610.7 (282.1 to 939.2) | +34.1% |
| peak inflight at endpoint | 32.0 (23.0 to 41.0) | 24.0 (18.0 to 30.0) | -25.0% |
| requests per sec | 601.3 | 846.1 (468.9 to 1223) | +40.7% |
| trigger share pct | 30.0 | 30.0 | +0.0% |

## Findings

- a-http-fast: v2 slower than master on statements per run: 636.6 against 17.8 (+3485.8%)
- a-http-fast: v2 slower than master on commits per run: 169.7 against 2.82 (+5910.1%)
- a-http-fast: v2 slower than master on WAL bytes per run: 36255 against 6798 (+433.3%)
- a-http-fast: v2 slower than master on server CPU per run: 2012 ms against 2.60 ms (+77411.3%)
- a-http-fast: v2 slower than master on Postgres CPU per run: 480.3 ms against 3.72 ms (+12797.9%)
- a-http-fast: v2 slower than master on backlog at load end: 9542 against 4574 (+108.6%)
- a-http-fast-100: v2 slower than master on trigger api p99: 16.5 ms against 10.6 ms (+56.2%)
- a-http-fast-100: v2 slower than master on statements per run: 95.6 against 49.8 (+92.1%)
- a-http-fast-100: v2 slower than master on commits per run: 19.0 against 9.18 (+107.3%)
- a-http-fast-100: v2 slower than master on WAL bytes per run: 19693 against 9573 (+105.7%)
- a-http-fast-100: v2 slower than master on server CPU per run: 5.11 ms against 3.37 ms (+51.9%)
- a-http-fast-100: v2 slower than master on Postgres CPU per run: 12.4 ms against 7.83 ms (+58.4%)
- a-http-fast-100: v2 slower than master on drain secs after load: 0.02 against 0.01 (+79.7%)
- a-http-fast-300: v2 slower than master on triggers accepted per second: 149.9 against 243.2 (-38.4%)
- a-http-fast-300: v2 slower than master on runs completed per second: 148.8 against 243.6 (-38.9%)
- a-http-fast-300: v2 slower than master on runs completed: 17988 against 29420 (-38.9%)
- a-http-fast-300: v2 slower than master on error rate: 50.03 against 18.28 (+173.7%)
- a-http-fast-300: v2 slower than master on 429 rate: 49.94 against 18.28 (+173.2%)
- a-http-fast-300: v2 slower than master on completed during load per sec: 149.9 against 243.1 (-38.4%)
- a-http-fast-300: v2 slower than master on drain secs after load: 0.87 against 0.37 (+135.6%)
- a-http-fast-pool200: v2 slower than master on runs completed per second: 251.6 against 359.7 (-30.0%)
- a-http-fast-pool200: v2 slower than master on trigger to start p50: 68200 ms against 12900 ms (+428.7%)
- a-http-fast-pool200: v2 slower than master on trigger to start p99: 73235 ms against 24717 ms (+196.3%)
- a-http-fast-pool200: v2 slower than master on statements per run: 47.5 against 40.4 (+17.5%)
- a-http-fast-pool200: v2 slower than master on commits per run: 9.30 against 6.91 (+34.6%)
- a-http-fast-pool200: v2 slower than master on WAL bytes per run: 20556 against 9625 (+113.6%)
- a-http-fast-pool200: v2 slower than master on server CPU per run: 2.96 ms against 2.29 ms (+29.7%)
- a-http-fast-pool200: v2 slower than master on Postgres CPU per run: 8.57 ms against 5.36 ms (+59.8%)
- a-http-fast-pool200: v2 slower than master on backlog at load end: 30126 against 3096 (+873.0%)
- a-http-fast-pool200: v2 slower than master on completed during load per sec: 132.3 against 350.8 (-62.3%)
- a-http-fast-pool200: v2 slower than master on drain secs after load: 69.5 against 7.20 (+865.5%)
- b-tenants-pool200: v2 slower than master on triggers accepted per second: 564.9 against 743.9 (-24.1%)
- b-tenants-pool200: v2 slower than master on runs completed per second: 149.9 against 404.6 (-62.9%)
- b-tenants-pool200: v2 slower than master on runs completed: 31910 against 78039 (-59.1%)
- b-tenants-pool200: v2 slower than master on runs not completed: 35894 against 11676 (+207.4%)
- b-tenants-pool200: v2 slower than master on error rate: 43.50 against 25.24 (+72.3%)
- b-tenants-pool200: v2 slower than master on 429 rate: 43.43 against 25.24 (+72.1%)
- b-tenants-pool200: v2 slower than master on trigger to start p99: 117825 ms against 96085 ms (+22.6%)
- b-tenants-pool200: v2 slower than master on commits per run: 6.76 against 5.82 (+16.1%)
- b-tenants-pool200: v2 slower than master on WAL bytes per run: 17959 against 10700 (+67.8%)
- b-tenants-pool200: v2 slower than master on server CPU per run: 2.21 ms against 1.82 ms (+21.4%)
- b-tenants-pool200: v2 slower than master on completed during load per sec: 100.6 against 181.7 (-44.6%)
- b-tenants-pool200: v2 slower than master on drain secs after load: 89.9 against 75.9 (+18.4%)
- b-tenants-pool200: v2 slower than master on never started: 35894 against 11676 (+207.4%)
- c-chain: v2 slower than master on triggers accepted per second: 21.6 against 52.2 (-58.6%)
- c-chain: v2 slower than master on runs completed per second: 126.5 against 182.2 (-30.6%)
- c-chain: v2 slower than master on chain total p50: 10389 ms against 7191 ms (+44.5%)
- c-chain: v2 slower than master on chain total p99: 11859 ms against 8234 ms (+44.0%)
- c-chain: v2 slower than master on completion to next step p50: 210.6 ms against 155.1 ms (+35.8%)
- c-chain: v2 slower than master on completion to next step p99: 452.7 ms against 261.2 ms (+73.3%)
- c-chain: v2 slower than master on trigger to start p50: 282.4 ms against 144.0 ms (+96.1%)
- c-chain: v2 slower than master on trigger to start p99: 1118 ms against 653.2 ms (+71.2%)
- c-chain: v2 slower than master on statements per run: 112.6 against 61.0 (+84.7%)
- c-chain: v2 slower than master on commits per run: 34.0 against 23.9 (+42.5%)
- c-chain: v2 slower than master on WAL bytes per run: 25646 against 10671 (+140.3%)
- c-chain: v2 slower than master on server CPU per run: 4.36 ms against 2.49 ms (+75.3%)
- c-chain: v2 slower than master on Postgres CPU per run: 12.9 ms against 6.28 ms (+105.2%)
- c-fanout: v2 slower than master on runs completed per second: 97.5 against 121.2 (-19.5%)
- c-fanout: v2 slower than master on child start spread p50: 9160 ms against 7356 ms (+24.5%)
- c-fanout: v2 slower than master on child start spread p99: 9540 ms against 7624 ms (+25.1%)
- c-fanout: v2 slower than master on fan out total p50: 9778 ms against 8260 ms (+18.4%)
- c-fanout: v2 slower than master on fan out total p99: 10668 ms against 8482 ms (+25.8%)
- c-fanout: v2 slower than master on last child to join p99: 168.3 ms against 111.2 ms (+51.3%)
- c-fanout: v2 slower than master on trigger to start p50: 237.0 ms against 150.6 ms (+57.3%)
- c-fanout: v2 slower than master on trigger to start p99: 269.4 ms against 235.3 ms (+14.5%)
- c-fanout: v2 slower than master on statements per run: 117.1 against 79.9 (+46.5%)
- c-fanout: v2 slower than master on commits per run: 29.8 against 24.3 (+22.7%)
- c-fanout: v2 slower than master on WAL bytes per run: 32080 against 20779 (+54.4%)
- c-fanout: v2 slower than master on server CPU per run: 8.76 ms against 7.42 ms (+18.1%)
- c-fanout: v2 slower than master on Postgres CPU per run: 13.8 ms against 8.64 ms (+60.1%)
- d-schedules: v2 slower than master on statements per run: 44.3 against 4.20 (+953.7%)
- d-schedules: v2 slower than master on commits per run: 11.4 against 1.09 (+950.1%)
- d-schedules: v2 slower than master on WAL bytes per run: 17165 against 590.8 (+2805.6%)
- d-schedules: v2 slower than master on server CPU per run: 2.95 ms against 0.17 ms (+1645.3%)
- d-schedules: v2 slower than master on Postgres CPU per run: 11.3 ms against 0.25 ms (+4422.3%)
- e-slow: v2 slower than master on fast trigger to start p99: 37295 ms against 26436 ms (+41.1%)
- e-slow: v2 slower than master on slow trigger to answer p99: 39302 ms against 28444 ms (+38.2%)
- e-slow: v2 slower than master on slow trigger to start p99: 37301 ms against 26443 ms (+41.1%)
- e-slow: v2 slower than master on trigger to start p99: 37296 ms against 26436 ms (+41.1%)
- e-slow: v2 slower than master on statements per run: 53.6 against 35.8 (+49.8%)
- e-slow: v2 slower than master on commits per run: 11.0 against 6.03 (+81.9%)
- e-slow: v2 slower than master on WAL bytes per run: 20127 against 9236 (+117.9%)
- e-slow: v2 slower than master on Postgres CPU per run: 16.7 ms against 14.8 ms (+12.9%)
- e-slow: v2 slower than master on drain secs after load: 34.6 against 28.1 (+23.2%)
- f-api: v2 slower than master on triggers accepted per second: 0.12 against 150.2 (-99.9%)
- f-api: v2 slower than master on runs completed per second: 0.72 against 124.5 (-99.4%)
- f-api: v2 slower than master on runs completed: 22.0 against 9028 (-99.8%)
- f-api: v2 slower than master on error rate: 99.25 against 34.22 (+190.0%)
- f-api: v2 slower than master on 429 rate: 98.98 against 25.43 (+289.3%)
- f-api: v2 slower than master on api get job p50: 100.7 ms against 8.95 ms (+1024.5%)
- f-api: v2 slower than master on api get job p99: 176.2 ms against 64.7 ms (+172.4%)
- f-api: v2 slower than master on api get run p50: 58.4 ms against 7.66 ms (+662.8%)
- f-api: v2 slower than master on api get run p99: 111.1 ms against 89.9 ms (+23.6%)
- f-api: v2 slower than master on api list jobs p50: 94.3 ms against 11.0 ms (+759.4%)
- f-api: v2 slower than master on api list jobs p99: 164.2 ms against 80.1 ms (+104.8%)
- f-api: v2 slower than master on api trigger p50: 30128 ms against 44.7 ms (+67226.8%)
- f-api: v2 slower than master on api trigger p99: 30152 ms against 207.3 ms (+14443.7%)
- f-api: v2 slower than master on statements per run: 2212 against 45.1 (+4805.1%)
- f-api: v2 slower than master on commits per run: 711.4 against 8.40 (+8370.6%)
- f-api: v2 slower than master on WAL bytes per run: 322199 against 8518 (+3682.6%)
- f-api: v2 slower than master on server CPU per run: 1258 ms against 5.52 ms (+22678.4%)
- f-api: v2 slower than master on Postgres CPU per run: 1290 ms against 19.6 ms (+6496.3%)
- f-api: v2 slower than master on completed during load per sec: 0.37 against 38.0 (-99.0%)
- f-api: v2 slower than master on goodput per sec: 1.38 against 435.5 (-99.7%)
- f-api-pool100: v2 slower than master on triggers accepted per second: 52.9 against 162.0 (-67.4%)
- f-api-pool100: v2 slower than master on runs completed per second: 46.8 against 126.9 (-63.1%)
- f-api-pool100: v2 slower than master on runs completed: 3192 against 9740 (-67.2%)
- f-api-pool100: v2 slower than master on error rate: 55.95 against 30.28 (+84.8%)
- f-api-pool100: v2 slower than master on 429 rate: 49.68 against 20.71 (+139.9%)
- f-api-pool100: v2 slower than master on api get job p50: 21.4 ms against 12.4 ms (+71.7%)
- f-api-pool100: v2 slower than master on api get job p99: 271.2 ms against 113.7 ms (+138.6%)
- f-api-pool100: v2 slower than master on api get run p50: 16.1 ms against 9.26 ms (+74.1%)
- f-api-pool100: v2 slower than master on api get run p99: 244.7 ms against 118.5 ms (+106.5%)
- f-api-pool100: v2 slower than master on api list jobs p50: 25.1 ms against 15.5 ms (+62.0%)
- f-api-pool100: v2 slower than master on api list jobs p99: 284.4 ms against 146.9 ms (+93.6%)
- f-api-pool100: v2 slower than master on api trigger p50: 126.8 ms against 84.9 ms (+49.4%)
- f-api-pool100: v2 slower than master on api trigger p99: 676.6 ms against 418.5 ms (+61.7%)
- f-api-pool100: v2 slower than master on statements per run: 56.0 against 44.5 (+25.9%)
- f-api-pool100: v2 slower than master on commits per run: 14.6 against 8.62 (+69.6%)
- f-api-pool100: v2 slower than master on WAL bytes per run: 20761 against 9942 (+108.8%)
- f-api-pool100: v2 slower than master on server CPU per run: 15.1 ms against 5.11 ms (+196.5%)
- f-api-pool100: v2 slower than master on Postgres CPU per run: 31.3 ms against 21.1 ms (+48.5%)
- f-api-pool100: v2 slower than master on goodput per sec: 161.1 against 475.4 (-66.1%)
- f-api-pool200: v2 slower than master on error rate: 31.53 against 24.36 (+29.4%)
- f-api-pool200: v2 slower than master on 429 rate: 22.23 against 13.64 (+63.0%)
- f-api-pool200: v2 slower than master on api get job p50: 26.2 ms against 19.7 ms (+32.7%)
- f-api-pool200: v2 slower than master on api get job p99: 242.3 ms against 143.0 ms (+69.5%)
- f-api-pool200: v2 slower than master on api get run p50: 18.7 ms against 12.7 ms (+47.4%)
- f-api-pool200: v2 slower than master on api get run p99: 241.3 ms against 104.2 ms (+131.5%)
- f-api-pool200: v2 slower than master on api list jobs p50: 30.6 ms against 24.1 ms (+27.1%)
- f-api-pool200: v2 slower than master on api list jobs p99: 251.4 ms against 172.2 ms (+46.0%)
- f-api-pool200: v2 slower than master on statements per run: 48.5 against 42.7 (+13.4%)
- f-api-pool200: v2 slower than master on commits per run: 12.1 against 8.12 (+49.0%)
- f-api-pool200: v2 slower than master on WAL bytes per run: 18297 against 11863 (+54.2%)
- f-api-pool200: v2 slower than master on server CPU per run: 9.62 ms against 5.24 ms (+83.7%)
- f-api-pool200: v2 slower than master on backlog at load end: 9002 against 7747 (+16.2%)
- f-api-pool200: v2 slower than master on drain secs after load: 31.9 against 13.6 (+134.8%)
- f-api-pool200: v2 slower than master on failed requests: 14126 against 8769 (+61.1%)

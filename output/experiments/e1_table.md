| master | cores | years | input partitions | time (s) | speed-up vs local[1] | stages | tasks | shuffle write (MB) | shuffle read (MB) |
|---|---|---|---|---|---|---|---|---|---|
| local[1] | 1 | 2023 | 48 | 179.3 | 1.00x | 2 | 96 | 0.21 | 0.21 |
| local[2] | 2 | 2023 | 48 | 129.3 | 1.39x | 2 | 96 | 0.21 | 0.21 |
| local[4] | 4 | 2023 | 48 | 106.5 | 1.68x | 2 | 96 | 0.21 | 0.21 |
| local[*] | 12 | 2023 | 48 | 91.0 | 1.97x | 2 | 96 | 0.21 | 0.21 |
| local[*] | 12 | 2023-2024 | 48 | 162.2 | - | 2 | 96 | 0.27 | 0.27 |
| local[*] | 12 | 2022-2023-2024 | 48 | 259.1 | - | 2 | 96 | 0.3 | 0.3 |
| local[*] | 12 | 2023 | 1 per file | 959.1 | 0.19x | 2 | 24622 | 1.22 | 1.22 |

Cache comparison (same 2 queries, 1 year):

| variant | time (s) | stages | tasks |
|---|---|---|---|
| no cache: each action re-reads and re-parses all CSV files | 107.7 | 3 | 144 |
| MEMORY_AND_DISK: first action (count) reads, parses and stores the RDD | 82.9 | 1 | 48 |
| MEMORY_AND_DISK: same two queries served from the cache | 11.1 | 3 | 144 |
| Storage tab: [{'name': 'PythonRDD', 'numCachedPartitions': 48, 'memoryUsed': 122785375, 'diskUsed': 0}] | | | |

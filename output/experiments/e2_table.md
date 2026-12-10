| test | variant | time (s) | stages | tasks | shuffle write (MB) | shuffle read (MB) | same result |
|---|---|---|---|---|---|---|---|
| aggregation | groupByKey | 4.3 | 2 | 96 | 15.55 | 15.55 | True |
| aggregation | reduceByKey | 4.0 | 2 | 96 | 0.21 | 0.21 | True |
| country lookup | broadcast variable | 4.9 | 2 | 96 | 0.21 | 0.21 | True |
| country lookup | RDD join (leftOuterJoin) | 10.1 | 3 | 180 | 17.6 | 17.6 | True |

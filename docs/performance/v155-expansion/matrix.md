| Graph / query | Rows/request | Median ms/request | Range ms/request | Median B/request | Median allocations/request |
| --- | ---: | ---: | ---: | ---: | ---: |
| sparse/count | 1 | 0.694 | 0.666–0.694 | 792,367 | 7,034 |
| sparse/full_paths | 256 | 0.778 | 0.716–0.784 | 861,770 | 8,534 |
| sparse/limited_paths | 10 | 0.411 | 0.404–0.413 | 433,309 | 4,072 |
| sparse/ordered_top10 | 10 | 0.973 | 0.963–1.062 | 987,820 | 8,407 |
| sparse/indexed_leaf | 1 | 0.088 | 0.084–0.092 | 28,352 | 328 |
| dense/count | 1 | 9.037 | 8.931–9.394 | 12,777,111 | 99,473 |
| dense/full_paths | 4096 | 10.247 | 9.758–10.460 | 13,920,967 | 124,012 |
| dense/limited_paths | 10 | 4.381 | 4.378–4.461 | 6,644,947 | 50,416 |
| dense/ordered_top10 | 10 | 14.738 | 14.713–14.783 | 15,858,142 | 120,046 |
| dense/indexed_leaf | 16 | 0.159 | 0.158–0.159 | 112,889 | 1,182 |

# Cypher parser comparison

NornicDB recorded the lowest median latency in 11 of 12 cases. FalkorDB led on the 8-term arithmetic chain at 2.89 µs per call, compared with 4.50 µs for NornicDB.

## What Lean proves

| Parser | Verified property | Scope |
| --- | --- | --- |
| NornicDB | The delimiter loop visits each input byte once on the modeled arithmetic chains. | The [single-visit theorem](NornicProofs/ParserScaling.lean) covers flat additive queries with decimal operands. |
| FalkorDB | The upstream grammar model checks binary operator precedence and associativity on 400 pairs and proves conditional properties about parser behavior. | Repeated addition is represented as one node with many operands, as modeled in [FalkorDB's Lean grammar](https://github.com/FalkorDB/FalkorDB/blob/2ad2e04750e49d820e98409befea5ad4c40f76cd/proofs/parser_grammar/FalkorParserGrammar/Grammar.lean) and implemented in its [Rust operator parser](https://github.com/FalkorDB/FalkorDB/blob/2ad2e04750e49d820e98409befea5ad4c40f76cd/graph/src/parser/macro.rs#L151). The [upstream proof](https://github.com/FalkorDB/FalkorDB/tree/2ad2e04750e49d820e98409befea5ad4c40f76cd/proofs/parser_grammar) documents its Rust-to-model assumptions. |
| LadybugDB | The additive transformation loop condition alone visits at least n² child slots for n operands. | The [transformer](https://github.com/LadybugDB/ladybug/blob/v0.23.1/src/parser/transform/transform_expression.cpp#L178) invokes an [ANTLR getter](https://github.com/LadybugDB/ladybug/blob/v0.23.1/third_party/antlr4_runtime/src/ParserRuleContext.h#L113) that rebuilds a vector from all child slots at each condition check. |
| Neo4j | The additive AST fold constructs one addition node per term after the first and preserves operand order. | The [Cypher 25 listener](https://github.com/neo4j/neo4j/blob/2025.06.2/community/cypher/front-end/parser/v25/ast-factory/src/main/scala/org/neo4j/cypher/internal/parser/v25/ast/factory/ExpressionBuilder.scala) calls [astBinaryFold](https://github.com/neo4j/neo4j/blob/2025.06.2/community/cypher/front-end/parser/common/antlr-ast-common/src/main/scala/org/neo4j/cypher/internal/parser/ast/util/Util.scala), which seeds the fold and visits the remaining operator and operand pairs in order. The Lean model counts fold operations for flat sums. |

The [comparison model](NornicProofs/ParserComparison.lean) separates the cost of constructing the addition nodes from the cost of repeatedly discovering their operands. For LadybugDB, n operands and c child slots give exactly (n + 1) × c inspections in the condition. Since c ≥ n, the model proves the quadratic lower bound. The count excludes indexed getters and accumulated raw names. The model also bounds a single operand-vector scan plus one indexed access per operand by 2c operations. That optimization addresses operand access. The rest of the transformer, including construction of accumulated raw names, has its own cost.

## Measurement

The [inputs and harnesses](parser-comparison/) exercise the same 12 valid queries across three families and four widths. The harnesses ran sequentially, pinned to the same logical CPU in Docker Desktop on an Intel Core i9-9900KF. Each harness warms up each query and records five batches. The table uses 5,000 calls per warmup and batch for FalkorDB and Neo4j. NornicDB uses 5,000 calls for inputs under 400 bytes and 500 for larger inputs. LadybugDB uses 3,000 and 250 calls at the same split. The timings include the parse product each API normally constructs. The harnesses invoke parser entry points directly, without a plan cache, network, planner, or executor.

| Parser | Entry point and parse product |
| --- | --- |
| NornicDB at 6fe4ce5d1 | Go 1.27.4, ASTBuilder.Build, the clause-level AST |
| FalkorDB at 2ad2e0475 | Rust release build, Parser.parse, the unbound AST. The local harness omits the native graph-engine build script to link only the parser. |
| LadybugDB v0.23.1 | Shipped C++ library, Parser.parseQuery, the transformed statements |
| Neo4j 2025.06.2 | JDK 21, Cypher25AstParserFactory.statements, the Cypher 25 AST |

The measurements compare the cost of the stated entry points on this corpus. NornicDB uses the same AST builder as the parse mode in the [original scaling report](../../performance/benchmarks/parser-scaling/report.md). That report also measured native validation separately. NornicDB can reuse its retained syntax cache during repeated parses of identical text. AST products differ in granularity and documented language coverage. Invalid syntax, nested expressions, a production query mix, and end-to-end latency require separate measurements.

## Results

All four entry points completed all 12 valid queries. Each cell is the median of five batch means in microseconds per call. See the [raw batch measurements](parser-comparison/results.tsv).

| Query family | Width | NornicDB | FalkorDB | Neo4j | LadybugDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| arith_chain | 8 | 4.50 | 2.89 | 41.30 | 66.28 |
| where_and | 8 | 10.27 | 14.80 | 102.70 | 210.89 |
| return_items | 8 | 16.70 | 17.58 | 55.35 | 117.55 |
| arith_chain | 32 | 6.14 | 9.64 | 24.89 | 274.35 |
| where_and | 32 | 16.98 | 56.77 | 91.38 | 661.34 |
| return_items | 32 | 47.07 | 115.93 | 75.35 | 403.24 |
| arith_chain | 128 | 14.36 | 78.98 | 92.60 | 1993.18 |
| where_and | 128 | 50.01 | 224.12 | 355.16 | 2890.05 |
| return_items | 128 | 171.51 | 248.18 | 309.67 | 1737.11 |
| arith_chain | 512 | 52.33 | 155.18 | 433.80 | 28346.19 |
| where_and | 512 | 195.22 | 893.62 | 1380.21 | 12858.09 |
| return_items | 512 | 643.74 | 869.02 | 1195.89 | 7076.14 |

## NornicDB allocations

Heap bytes and allocations per call come from separate warmed batches.

| Query family | Width | Bytes per call | Allocations per call |
| --- | ---: | ---: | ---: |
| arith_chain | 8 | 1,064 | 13 |
| where_and | 8 | 4,072 | 37 |
| return_items | 8 | 8,256 | 75 |
| arith_chain | 32 | 1,064 | 13 |
| where_and | 32 | 4,808 | 37 |
| return_items | 32 | 27,360 | 199 |
| arith_chain | 128 | 1,064 | 13 |
| where_and | 128 | 7,912 | 37 |
| return_items | 128 | 105,088 | 683 |
| arith_chain | 512 | 1,064 | 13 |
| where_and | 512 | 22,760 | 37 |
| return_items | 512 | 408,192 | 2,607 |

## Reproduce

Pass `queries.tsv` as the sole argument to each harness. Output columns are workload and operand count, batch index, and mean elapsed nanoseconds per call. Report the median across the five batches for each workload.

- NornicDB. Copy `nornic-parser.go.txt` to a scratch `.go` file and build it from the pinned checkout with `go build -tags noui,nolocalllm -o nornic-parser /path/to/nornic-parser.go`. Set `GOMAXPROCS=1` when running it.
- FalkorDB. Place `falkor-parser.rs` under `graph/examples/nornic_parser_compare.rs` in a disposable pinned checkout. Build with `cargo build --locked --release -p graph --example nornic_parser_compare`. If building without the graph engine's native dependencies, temporarily move `graph/build.rs` out of the checkout and restore it after compiling. The parser and its Rust dependencies are compiled from the pinned tree.
- LadybugDB. Compile `ladybug-parser.cpp` with GCC 14, `-std=c++20 -O3`, and include paths for `src/include`, `third_party/antlr4_runtime/src`, and `third_party/antlr4_cypher/include` in the tagged checkout. Link `-llbug` from the published Linux v0.23.1 library and make that library available to the dynamic loader.
- Neo4j. In the release container compile with `javac -cp '/var/lib/neo4j/lib/*' Neo4jParserCompare.java`. Run with `java -XX:ActiveProcessorCount=1 -Xms256m -Xmx1g -cp '.:/var/lib/neo4j/lib/*' Neo4jParserCompare queries.tsv`.

<span style="font-family:Verdana; font-size:10px;">

1. How does Spark’s DAG scheduler convert a logical plan into stages and tasks?

Spark starts with a logical plan (what you want). The Catalyst optimizer rewrites and optimizes that into a physical plan (how to do it). The DAG Scheduler then inspects the physical plan and breaks it into stages at shuffle boundaries.

Narrow transformations (map, filter) stay in the same stage because they don’t require data reshuffle.
Wide transformations (groupBy, reduceByKey, join) cause shuffle and therefore become stage boundaries.
Within each stage, Spark divides work into tasks — one task per partition — and the TaskScheduler sends tasks to executors. The DAG scheduler tracks task failures and coordinates stage retries.

2. Why does Spark use Tungsten’s off-heap memory management instead of relying only on JVM heap?

JVM heap has object overhead and GC pauses. Tungsten uses off-heap buffers and compact binary formats to:

Reduce GC overhead (fewer Java objects).
Store data in contiguous memory for CPU-friendly access (better cache locality).
Enable zero-copy serialization and faster I/O.
Result: less GC latency, lower memory overhead, and faster serialization/deserialization for large data.

3. What’s the role of the Catalyst optimizer, and how does it rewrite queries internally?

Catalyst is Spark’s query optimizer framework. Internally it has phases:

Analysis: resolve column/table names and types.
Logical optimization: rewrite logical plan (predicate pushdown, constant folding, projection pruning).
Physical planning: generate several physical plans and estimate costs.
Codegen: generate optimized Java bytecode or leverage vectorized operators.
Catalyst uses rule-based and cost-based transforms to produce efficient execution plans.

4. How do narrow vs. wide transformations affect task scheduling and shuffle boundaries?

Narrow transformations: each output partition depends on a small number of input partitions (no shuffle). They can be pipelined in one stage — fewer tasks and lower overhead.
Wide transformations: require data redistribution across partitions (shuffle). Spark creates a shuffle write and shuffle read, which becomes a stage boundary. Wide transformations cause more network I/O, disk spill, and synchronization — they’re the expensive parts.

5. Why does Spark spill data to disk during shuffle, and how does it decide when to spill?

Shuffle writes and aggregations use in-memory buffers. When buffers exceed configured memory thresholds (executor memory minus overhead), Spark spills intermediate data to disk to avoid OOM. Decision is based on: current memory usage, configured off-heap/on-heap memory limits, and thresholds in shuffle/aggregation code. Spilling trades disk I/O for safety (prevent crashes) but costs performance.

6. How does Spark decide the number of shuffle partitions at runtime when AQE is enabled?

With Adaptive Query Execution (AQE), Spark collects runtime stats (actual sizes of shuffled partitions). Based on these stats it may:

Coalesce small partitions into fewer partitions to reduce task overhead.
Increase partitions if skew/large partitions exist (via splitting).
AQE uses heuristics and thresholds (configurable) to pick an optimized shuffle partition count after observing real data distribution.

7. What’s the difference between broadcast hash join and shuffle hash join at execution level?

Broadcast hash join: small table is serialized and sent (broadcast) to every executor. Each executor performs the join locally against its partition of the big table → no shuffle for the big table. Fast if one table is small enough to fit in memory.
Shuffle hash join (or sort-merge join): both sides are repartitioned by join key across executors (shuffle), then each partition performs join work locally. Requires heavy network I/O and sorting; used when both sides are large.

8. How does Spark track lineage, and why does this allow recomputation instead of checkpoints?

Spark records transformations as a lineage DAG of RDD/DataFrame transformations. If a partition is lost, Spark can recompute it by replaying the lineage from original sources rather than recovering from disk. This is efficient for fault tolerance when recomputation cost is cheaper than writing checkpoints. Checkpointing is used when lineage is too long or recomputation is expensive.

9. What happens when an executor runs out of memory during a shuffle task?

If memory is insufficient, Spark will spill intermediate buffers to disk. If spilling still can’t free enough memory, the executor may throw an OutOfMemoryError, causing task failure. The DAG scheduler retries the task; if failures repeat, the job fails. Tuning memory, increasing executor size, or reducing parallelism often fixes this.

10. How does Spark speculative execution detect slow tasks (“stragglers”) and recover?

Speculative execution monitors task progress rates across attempts. If a task is much slower than the median progress for that stage (based on thresholds), Spark launches a speculative duplicate of the task on another executor. The first successful attempt’s output is accepted; the other is killed. This mitigates effects of slow machines or straggler tasks.

11. How does Databricks cluster manager differ from native Spark YARN/K8s schedulers?

Databricks runs a managed cluster service integrated with the cloud provider:

It handles fast provisioning via cloud APIs, lifecycle (start/stop), autoscaling, and pre-warmed pools.
Has a control plane for job orchestration, logging, and security (secrets, credential passthrough).
Optimized for interactive UX, workspace integration, and billing.
Compared to YARN/K8s, Databricks hides infrastructure complexity and adds higher-level cluster lifecycle features and proprietary optimizations.

12. Why are job clusters cheaper than all-purpose clusters in terms of billing mechanics?

Job clusters are ephemeral: spun up for a job and terminated immediately after. This avoids paying for idle time. All-purpose clusters are long-lived (interactive), so they may sit idle and incur VM costs. Also, job clusters are optimized for non-interactive runtimes (simpler isolation, smaller overhead), so billing DBU rates for jobs are typically lower.

13. How does Databricks handle library/package isolation across different clusters?

Databricks associates libraries with clusters at creation time (init scripts, cluster libraries). Each cluster has an isolated environment (its own driver/executors). Databricks also supports container-based isolation and library-scoped installs, plus workspace-level repos. This prevents library conflicts across clusters and makes dependency management per-cluster.

14. What’s the role of the driver proxy and control plane in Databricks-managed clusters?

Control plane (Databricks-managed) handles job scheduling, REST APIs, UI, security, and metadata — outside the customer VNet.
Driver proxy / Control agent (on the cluster) maintains secure control-channel communication: receive commands, forward logs, manage liveliness, and implement autoscaling actions. The proxy enables the control plane to talk to in-VNet clusters without exposing the cluster directly.

15. How does the Databricks runtime improve shuffle performance compared to open-source Spark?

Databricks runtime applies proprietary optimizations: tuned shuffle managers, better memory tuning defaults, faster serializers, and improvements in network I/O handling. They also integrate optimized partitions, tuned GC settings, and sometimes native libraries which reduce shuffle write/read overhead and lower serialization cost.

16. What happens internally when you enable autoscaling on a Databricks cluster?

The autoscaler monitors pending tasks, executor utilization, and queue lengths. When it sees sustained pending work, it calls cloud APIs to provision new worker VMs and adds them to the Spark cluster. When workers are idle beyond thresholds, it decommissions nodes (draining executors gracefully). The autoscaler balances scale speed and cost by using backoff and minimal step sizes to avoid thrashing.

17. How does Databricks SQL warehouse differ architecturally from a standard Spark cluster?

Databricks SQL warehouses are specialized for SQL: they use a serverless-ish, decoupled architecture with highly optimized query engines (Photon), connection pooling, concurrency controls, and auto-scaling tuned for BI query patterns. They prioritize fast ad-hoc SQL latency, caching, and workload isolation compared to general-purpose Spark clusters designed for ETL/ML.

18. How does Databricks handle credential passthrough for secure ADLS access?

Databricks supports credential passthrough where user credentials (Azure AD tokens) or service principals are used to access ADLS. Under the hood this uses token delegation: the cluster driver and executors get short-lived tokens scoped to the user or service principal so the storage calls are authenticated per-user. This avoids storing long-lived keys and preserves user-level access control and auditing.

19. What internal changes make Photon faster than the JVM-based execution engine?

Photon is implemented in native C++ with vectorized operators, low-level memory layouts, SIMD utilization, and optimized CPU kernels. It reduces object allocation, eliminates some JVM overhead, and fuses operators to minimize memory passes. These low-level optimizations reduce CPU cycles per row and improve throughput and latency.

20. Why do Databricks Delta Live Tables pipelines consume DBUs differently than jobs clusters?

DLT pipelines are managed, continuous, and optimized. The control plane performs orchestration, optimizes resource usage, and may reuse compute efficiently. Pricing/DBU consumption reflects pipeline guarantees (continuous processing, monitoring, lineage). Job clusters are ephemeral single-run compute and billed differently. DLT may include overhead for the managed features in its DBU accounting.

21. How does Delta ensure atomic commits when multiple writers update the same table concurrently?

Delta uses optimistic concurrency control and a versioned commit protocol in _delta_log. A writer prepares a commit file (JSON) for the next version. Commit success requires that no newer version exists; otherwise the writer fails and must retry with the updated snapshot. The commit is atomic in the sense that once the commit file is visible, the new version is the single authoritative state.

22. Why does the _delta_log use JSON and Parquet files together for metadata?

JSON commit files: small, append-only, human-readable records of each commit (easy to append and audit).
Parquet checkpoints: compact, columnar snapshot of the state after N commits (fast to read).
Mixing them gives the benefits of easy append (JSON commits) and fast recovery/reads (Parquet checkpoints) — a practical balance between write simplicity and read performance.

23. What happens internally during OPTIMIZE when compacting small files?

OPTIMIZE reads metadata to find small files, plans a rewrite (bin-packing) to combine many small Parquet files into fewer big ones, writes the new files, and then atomically commits the replacement in the _delta_log (adds entries for new files and removes old ones). Readers switch to the new files because the log now references the compacted files.

24. How does Delta Lake implement schema evolution without rewriting the entire dataset?

Delta records schema changes in commit metadata and allows new data files to be written with the evolved schema. Readers can merge schemas at read-time or the system can use mergeSchema to logically combine schemas. Since existing files keep their original schema and new files have the new schema, Delta reads can reconcile them without rewriting all existing files—only affected partitions may need adjustment.

25. What’s the internal difference between DELETE in Delta Lake vs. deleting files manually from storage?

DELETE in Delta: writes a commit in _delta_log that marks specific rows/files as removed. The table metadata tracks logical deletion, and readers follow the latest snapshot.
Manual file delete: removes physical files in storage but the _delta_log still references them → leads to inconsistent state and query errors. Proper deletion must update the transaction log so the table’s metadata and snapshots stay consistent.
 

Part 2 – Performance Tuning, Cost & Cluster Internals (Q26–Q50)

26. How does SIMD in Photon’s vectorized engine read data in parallel?
Photon stores data in columnar batches. Instead of reading one value at a time, it loads entire column chunks into CPU registers. SIMD (Single Instruction, Multiple Data) lets one CPU instruction operate on multiple values in parallel (e.g., add 8 integers at once). This dramatically speeds up filters, aggregations, and scans.

27. How does billing work internally in Databricks between DBUs and VM costs?

VM cost → starts the moment Azure provisions the VM (even if idle).
DBU cost → billed per second of actual usage, tied to the Databricks runtime (e.g., Photon vs. Standard runtime has different DBU rates).
So, if a cluster is up but no jobs are running, you still pay for VM but not DBUs.
28. Why can shuffle operations cause performance bottlenecks in Spark jobs?
During shuffle (joins/aggregations), Spark must redistribute data across executors. This creates network I/O, disk spill, and serialization overhead. If partitions are too many or skewed, shuffle dominates job runtime.

29. How does Adaptive Query Execution (AQE) decide to change join strategies at runtime?
AQE collects runtime statistics on partition sizes. If one table turns out much smaller, Spark switches from shuffle join to broadcast join. Similarly, if skew is detected, it splits large partitions into smaller ones for balance.

30. How are Delta file stats used for data skipping?
Every Parquet file stores min/max values per column in its metadata. When a query filter is applied, Delta reads these stats and skips entire files that cannot match. This reduces I/O and speeds up queries without scanning irrelevant data.

31. How does Auto Loader ensure exactly-once ingestion in streaming pipelines?
Auto Loader keeps a checkpoint of ingested files in a Delta table. Before processing a file, it checks whether the file’s path is already recorded. If yes, it skips it, ensuring no duplicate ingestion even if the job restarts.

32. What happens internally when a Delta table is vacuumed?
VACUUM removes data files no longer referenced by the transaction log. It scans _delta_log for active file references, deletes obsolete files, and updates metadata. Until vacuum runs, old versions remain available for time travel.

33. Why can too many partitions hurt performance in Spark jobs?
If a DataFrame has thousands of tiny partitions, Spark creates many small tasks. Each task has scheduling overhead. The CPU spends more time in task coordination than real work, leading to poor efficiency.

34. How does Databricks handle worker node loss during job execution?
Spark uses lineage information. If a node fails, Spark recomputes lost partitions on other nodes using lineage DAG. For shuffle data, Spark retries from surviving replicas. This makes jobs fault tolerant without restarting completely.

35. How does Databricks decide when to scale clusters up or down?
The autoscaler monitors pending task queue length and executor utilization. If tasks are waiting, it adds workers. If workers are idle for a while, it removes them. Scaling decisions balance cost with performance.

36. Why does Photon improve performance even for simple filters?
Photon uses vectorized execution + SIMD + cache-friendly memory layouts. Even simple WHERE age > 30 queries scan millions of rows faster because multiple rows are compared in one CPU instruction, and memory fetches are sequential.

37. How do broadcast joins avoid shuffle overhead?
In broadcast joins, Spark sends the small table to every executor. Each executor then joins it with its local partition of the big table. No data reshuffling is needed across nodes, drastically cutting network I/O.

38. How does spot instance eviction impact Databricks workloads?
If a spot VM is evicted, Spark reassigns its tasks to other workers. However, shuffle-heavy jobs may need to recompute lost shuffle data, causing delays. For critical jobs, mixing spot with on-demand nodes reduces risk.

39. How does caching (Delta Cache vs Spark Cache) differ internally?

Spark Cache → keeps data in JVM memory (per executor). Limited by heap size.
Delta Cache → stores Parquet blocks on local SSDs in native format. Larger capacity, shared across queries, survives restarts.
40. How does the Databricks driver manage cluster execution?
The driver holds the SparkContext and job DAG. It schedules tasks on executors, tracks progress, retries failures, and aggregates results. If the driver dies, the whole job fails (so HA is usually handled with retries).

41. Why can schema enforcement slow down streaming ingestion?
Every record must be validated against schema. If schema evolution is enabled, Spark may re-check and adapt schema dynamically. This validation adds CPU overhead, especially for high-velocity streams with complex nested schemas.

42. How does Delta handle concurrent read + write scenarios?
Readers always see a snapshot of the table (isolation). Writers append new versions to the log. Readers are unaffected until they explicitly query the new version. This snapshot isolation guarantees consistency without blocking readers.

43. What is the difference between driver memory and executor memory in cluster configuration?

Driver memory → stores SparkContext, job plan, metadata. Needed for coordination.
Executor memory → stores actual data partitions, shuffle buffers, cached data. Needed for computation.
Too little driver memory = job planning failures. Too little executor memory = shuffle spills.
44. Why does skew happen in Spark jobs, and how can it be mitigated?
Skew occurs when some partitions get much more data than others (e.g., joining on a column where one key dominates). Mitigation = salting keys, repartitioning, or skew hints to split heavy keys across multiple partitions.

45. How does OPTIMIZE with Z-ORDER differ from regular OPTIMIZE?

Regular OPTIMIZE → merges small files into bigger ones.
OPTIMIZE ZORDER → also reorganizes data within files based on column values, improving filter performance.
46. What happens internally when you enable Auto Optimize on a Delta table?
Each write is followed by a background compaction task that merges small files. The transaction log is updated to reflect new compacted files, reducing the need for frequent manual OPTIMIZE runs.

47. How does Databricks enforce cluster isolation in multi-tenant environments?
Each cluster runs inside an isolated VM set with its own Spark driver and executors. Unity Catalog enforces security policies, while Azure VNet rules isolate clusters at network level. This prevents data leakage across tenants.

48. Why does Photon outperform Spark in JSON/Parquet parsing?
Photon uses native C++ parsers optimized for SIMD and memory layouts. Spark’s JVM parsers involve more object creation and garbage collection. This makes Photon much faster at reading semi-structured data.

49. How does DBFS (Databricks File System) work internally?
DBFS is an abstraction layer over cloud storage (ADLS, Blob). It mounts object storage as if it’s a POSIX file system. Writes are actually stored in cloud storage, but cached locally for speed.

50. How do DBU billing rates differ between workloads (All-purpose, Jobs, SQL, Photon)?

All-purpose clusters → higher DBU rate (shared, interactive).
Job clusters → cheaper (ephemeral).
SQL warehouses → charged per DBU-hour separately.
Photon-enabled runtimes → charge different DBU multipliers (but often lower overall cost since jobs finish faster).
</span>
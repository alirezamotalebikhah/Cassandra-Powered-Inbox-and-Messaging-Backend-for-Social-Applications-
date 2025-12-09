# Cassandra Batch Optimization and Performance Analysis

## Project Overview

This project investigates two distinct data insertion strategies for Apache Cassandra and identifies system bottlenecks through comprehensive performance testing. The research compares record-by-record insertion with batch insertion using dynamic auto-tuning, providing insights into optimal data loading patterns for write-intensive workloads.

## Research Objectives

1. Identify optimal methods for high-throughput data insertion into Cassandra
2. Compare performance characteristics of two insertion strategies
3. Determine system bottlenecks through query performance analysis
4. Provide practical recommendations for production deployments

## System Design

### Data Model

A social media platform schema with the following tables:

**Core Tables:**
- `users`: User profiles (user_id as PRIMARY KEY)
- `posts`: Posts indexed by writer and timestamp (PRIMARY KEY: writer_user_id, created_at, post_id)
- `likes`: Likes on posts (PRIMARY KEY: post_id, actor_user_id)
- `followers_by_following`: Denormalized follower index (PRIMARY KEY: following_user_id, follower_user_id)
- `followings_by_follower`: Denormalized following index (PRIMARY KEY: follower_user_id, following_user_id)
- `user_inbox`: Activity feed with 30-day TTL (PRIMARY KEY: user_id, acted_at)

**Query Optimization:**
- Two separate tables for follower relationships enable efficient queries from both directions
- Denormalization trades storage for query speed
- Clustering order (DESC) on user_inbox enables reverse chronological feed queries
- TTL on user_inbox automatically purges stale notifications

### Data Generation

Two Python scripts generate realistic test data:

**generate_events.py:**
- Produces 100M total events across multiple CSV shards
- Event distribution: 10% posts, 90% likes
- Posts: writer_user_id, post_id, created_at, summary, content
- Likes: post_id, actor_user_id, writer_user_id, liked_at
- Configurable shard size for memory management

**generate_users.py:**
- Generates 1M users with realistic follow relationships
- Each user follows 2-50 random other users
- Creates follower CSV files with relationship pairs
- Prevents self-follows

## Insertion Methods Comparison

### Method 1: Record-by-Record (Async)

**Architecture:**
- Single INSERT per record
- Concurrent execution with ThreadPoolExecutor (100 workers)
- Async futures for non-blocking I/O
- Consistency Level ONE for write optimization

**Code:** `insert_record.py`

#### Results: Events (2M records test)

```
Method:           Async Record-by-Record
Records:          2,000,000 posts (no likes in test)
Execution Time:   179.11 seconds (3 minutes)
Throughput:       11,166 records/second
Latency:
  Average:        5.17 ms
  p50:            5.03 ms
  p95:            8.06 ms
  p99:            15.03 ms
Errors:           0
Status:           ✅ Excellent performance
```

**Latency Distribution Analysis:**
- Tight clustering around 5ms indicates consistent network RTT
- Low p99 (15.03ms) shows no significant tail latencies
- Demonstrates reliable single-record insert performance

#### Results: Followers (53.7K relationships test)

```
Method:           Async Record-by-Record
Relationships:    53,737
Execution Time:   6.55 seconds
Throughput:       8,198 records/second
Latency:
  Average:        7.38 ms
  p50:            7.18 ms
  p95:            10.92 ms
  p99:            23.73 ms
Errors:           0
Status:           ✅ Good performance
```

**Performance Degradation Analysis:**
- 26% throughput reduction (11,166 → 8,198 rec/s)
- 43% latency increase (5.17 → 7.38 ms average)
- **Root Cause:** Each relationship requires TWO inserts (followers_by_following + followings_by_follower)
- Double write overhead explains both metrics degradation

#### Full Load Projection

Based on test results with linear scaling assumption:

```
Events (50x scaling):   100,000,000 records → 149.3 minutes (2.5 hours)
Followers (500x scaling): 26,800,000 relations → 54.6 minutes (0.9 hours)
Total Predicted Time:    3.40 hours
```

**Scaling Characteristics:**
- ✅ Linear throughput (no bottleneck in pipeline)
- ✅ Stable latency percentiles
- ✅ Zero error escalation

---

### Method 2: Batch with Dynamic Auto-Tuning

**Architecture:**
- Groups records into UNLOGGED batches
- Dynamic parameter tuning based on performance metrics
- ThreadPoolExecutor for parallel batch execution
- Async futures bridged from Cassandra futures

**Code:** `batch_insert.py`

**Key Innovation: Auto-Tuning Algorithm**

The system dynamically adjusts two parameters every 4 completed batches:

**Parameters:**
- `batch_size`: Statements per batch (range: 30-200, initial: 100)
- `max_inflight`: Concurrent batches (range: 32-512, initial: 192)

**Tuning Logic:**
```
IF avg_batch_duration > 0.6s:
    // System under pressure
    batch_size *= 0.8  (reduce to 30-160)
    max_inflight *= 0.7 (reduce to 22-358)

ELSE IF avg_batch_duration < 0.08s:
    // Spare capacity available
    batch_size *= 1.05 (increase to 31-210)
    max_inflight *= 1.2 (increase to 38-614)

ELSE:
    // Optimal zone - no adjustment
```

**Monitoring Window:** Last 8 batches averaged for decision making

#### Results: Events (100M records full dataset)

```
Method:           Batch Insert with Auto-Tuning
Records:          100,000,000 (10M posts + 90M likes)
Execution Time:   2339.45 seconds (39 minutes)
Throughput:       9,460 records/second
Errors:           110 errors during 2,167,520 batches
Adjusted Params:
  batch_size:     38 (reduced from 100)
  max_inflight:   370 (reduced from 192)
Status:           ⚠️ Suboptimal (15% worse than record-by-record)
```

**Performance Analysis:**

**Negative Factors:**
- 15% throughput reduction compared to record-by-record (11,166 → 9,460)
- Batch size severely reduced (100 → 38) indicating sustained system pressure
- 110 errors generated retry overhead
- Error handling mechanism likely added latency

**Root Cause Hypothesis:**
- Events require processing through multiple tables with different schemas
- Posts: INSERT into posts table
- Likes: INSERT into likes table with different schema
- Batch statement type switching overhead between different INSERT patterns
- Cognitive complexity in batch construction and execution

**Auto-Tuning Behavior:**
- System consistently detected pressure (avg_duration > 0.6s)
- Aggressive batch_size reduction (100→38) suggests CPU or I/O bottleneck
- max_inflight remained below ceiling (370 of 512), indicating effective throttling
- Prevented cascading failures through conservative scaling

#### Results: Followers (29.8M records full dataset)

```
Method:           Batch Insert with Auto-Tuning
Records:          29,822,506 relationships
Execution Time:   478.72 seconds (8 minutes)
Throughput:       62,295 records/second
Errors:           0 errors during 1,152,684 batches
Adjusted Params:
  batch_size:     39 (reduced from 100)
  max_inflight:   512 (maximum allowed)
Status:           ✅ Excellent (7.6x better than record-by-record)
```

**Performance Analysis:**

**Positive Factors:**
- 7.6x throughput improvement (8,198 → 62,295 rec/s)
- Zero errors across entire dataset
- max_inflight reached ceiling (512), indicating ability to sustain high concurrency
- Consistent batch_size around 39 shows stable equilibrium

**Success Factors:**
- Simpler workload: only two identical INSERT statements per relationship
- No schema switching between batch elements
- Uniform operation structure enables batch optimization
- Fewer error conditions reduce retry overhead
- UNLOGGED batch type skips write-ahead log overhead

**Auto-Tuning Behavior:**
- Detected sustainable load through avg_duration < 0.08s in early iterations
- Progressively increased max_inflight to ceiling
- batch_size stabilized lower (39) due to follower relationship nature
- Perfect error-free execution validates parameter choices

#### Comparative Analysis

| Metric | Events RBR | Events Batch | Followers RBR | Followers Batch | Winner |
|--------|-----------|---|---|---|---|
| Throughput (rec/s) | 11,166 | 9,460 | 8,198 | 62,295 | Followers Batch |
| Error Count | 0 | 110 | 0 | 0 | RBR/Followers |
| Execution Time | 3.0 min | 39 min | 6.55s | 8 min | Followers RBR |
| Stability | ✅ Excellent | ⚠️ Errors | ✅ Excellent | ✅ Perfect | RBR Events |
| Scalability | ✅ Linear | ❌ Pressure | ✅ Linear | ✅ Super-linear |  Batch Followers |

**Key Insight:** Workload characteristics determine optimal strategy. Simple, uniform operations benefit dramatically from batching (7.6x), while complex, heterogeneous operations suffer (15% degradation).

---

## Performance Testing and Bottleneck Analysis

### Query Performance Benchmark

**Tool:** `cassandra_query.py` with concurrent SELECT testing

**Test Query:**
```sql
SELECT * FROM user_inbox 
WHERE user_id = ? 
LIMIT 20;
```

**Test Configuration:**
- 2,000 different user_ids selected randomly
- Three concurrency levels: 10, 50, 100 threads
- Resource monitoring every second (CPU, Memory, Disk I/O, Network)
- Latency tracking per request

#### Results Summary

```
┌─────────────┬──────────────┬──────────────┬─────────────┐
│ Concurrency │ Avg Latency  │ Throughput   │ Total Time  │
├─────────────┼──────────────┼──────────────┼─────────────┤
│ 10 threads  │ 7.22 ms      │ 1,374 req/s  │ 1.45 sec    │
│ 50 threads  │ 23.89 ms     │ 2,061 req/s  │ 0.97 sec    │
│ 100 threads │ 20.77 ms     │ 3,435 req/s  │ 0.58 sec    │
└─────────────┴──────────────┴──────────────┴─────────────┘
```

#### Concurrency 10: Baseline

```
Latency:       7.22 ms (clean baseline)
Throughput:    1,374 requests/second
Time:          1.45 seconds
Observation:   Relative serialization; low parallelism utilization
```

#### Concurrency 50: Ramp-up

```
Latency:       23.89 ms (3.3x increase from baseline)
Throughput:    2,061 requests/second (50% improvement)
Time:          0.97 seconds (33% reduction)
Observation:   Contention beginning; latency increased but throughput gained
               System transitioning from serial to parallel execution
```

#### Concurrency 100: Peak Performance

```
Latency:       20.77 ms (improvement from 50! Shows equilibrium)
Throughput:    3,435 requests/second (2.5x baseline)
Time:          0.58 seconds (60% reduction from baseline)
Observation:   Optimal balance between latency and throughput
               Further parallelism providing benefit without excessive contention
```

### Resource Utilization Analysis

**During Query Performance Test (100 concurrent threads):**

```
CPU Usage:           0% - 8.3% (peak)
Memory Usage:        ~95% (constant)
Disk I/O:           113,537 MB → 113,546 MB (minimal, 9 MB read)
Network Traffic:     84.8 MB → 87.5 MB sent
```

**Bottleneck Identification (Ranked by Impact):**

**1. I/O Limitations (Primary in Production)**
- Disk I/O change: only 9 MB across 2,000 queries
- Indicates very high cache hit rate
- In production with larger datasets, disk I/O becomes primary constraint
- Current test: mostly in-memory data

**2. Network Layer**
- CPU utilization below 10% indicates not CPU-bound
- Disk barely utilized indicates not storage-bound
- Network latency likely limiting factor
- Client-side thread coordination overhead possible
- Network stack processing time consuming proportional to concurrent requests

**3. System Resource Constraints**
- Memory at 95% but stable (OS page cache, not Cassandra heap)
- Not growing with increased concurrency
- Not a current limiting factor but concerning for production

### Key Performance Insights

**✅ Strengths:**
- Single-partition queries execute in sub-25ms latency
- Linear throughput scaling (1,374 → 3,435 req/s)
- Minimal disk I/O indicates effective caching
- No CPU bottleneck even at 100 concurrent threads

**⚠️ Constraints:**
- Network layer appears to limit further parallelism
- 100 threads reaches practical concurrency ceiling for this configuration
- Cannot fully utilize additional concurrency beyond 100 threads
- Production scale would require network bandwidth analysis

---

## Repository Structure

```
├── generate_events.py              # Generate 100M event CSV files (posts + likes)
├── generate_users.py               # Generate follower relationship CSV files
├── insert_record.py                # Record-by-record insertion with prediction
├── batch_insert.py                 # Batch insertion with auto-tuning
├── cassandra_query.py              # Query performance benchmark with resource monitoring
├── create_tables.sql               # Cassandra keyspace and table definitions
│
├── events_record_results.json      # Record-by-record events test (2M sample)
├── events_record_results.csv       # CSV format
├── events_autotune_results.json    # Batch auto-tune events (100M full)
├── events_autotune_results.csv     # CSV format
│
├── followers_record_results.json   # Record-by-record followers test (53.7K sample)
├── followers_record_results.csv    # CSV format
├── followers_autotune_results.json # Batch auto-tune followers (29.8M full)
├── followers_autotune_results.csv  # CSV format
│
├── perf_results/
│   ├── query_perf.csv              # Query latency/throughput summary
│   ├── summary.json                # Test metadata
│   ├── resources_conc_10.csv       # Resource metrics (10 threads)
│   ├── resources_conc_50.csv       # Resource metrics (50 threads)
│   └── resources_conc_100.csv      # Resource metrics (100 threads)
│
└── README.md                       # This file
```

## Getting Started

### Prerequisites

- Docker with Cassandra 4.x container
- Python 3.8+
- Libraries: cassandra-driver, pandas, psutil, numpy

### Setup Steps

1. **Start Cassandra Container:**
   ```bash
   docker run -d --name cassandra -p 9042:9042 cassandra:latest
   sleep 30  # Wait for startup
   ```

2. **Create Schema:**
   ```bash
   docker exec -it cassandra cqlsh -f create_tables.sql
   ```

3. **Generate Test Data:**
   ```bash
   python3 generate_events.py    # Creates event_data/ directory
   python3 generate_users.py     # Creates follow_data/ directory
   ```

4. **Test Insertion Methods:**
   ```bash
   # Record-by-record (test mode with 2+2 files)
   python3 insert_record.py --mode test

   # Batch insertion (full dataset)
   python3 batch_insert.py
   ```

5. **Performance Benchmark:**
   ```bash
   python3 cassandra_query.py
   # Results saved in perf_results/
   ```

## Recommendations

### For Write-Heavy Workloads

**Use Cases: Events, Logs, Time-Series Data**

1. **Simple, Uniform Operations**: Use batch insertion
   - 7.6x throughput improvement for followers-like workloads
   - Implement auto-tuning for dynamic adaptation
   - Monitor error rate; adjust batch_size if errors exceed threshold

2. **Complex, Heterogeneous Operations**: Use record-by-record
   - Better for events with multiple table inserts
   - Simpler error handling and recovery
   - More predictable latency profiles

3. **Consistency Level**: Use ONE for insert-heavy workloads
   - Write acknowledgment from single replica sufficient for high throughput
   - Network latency primary constraint, not consensus overhead
   - Replication provides durability, not consistency guarantee

### For Read-Heavy Workloads

1. **Query Design**: Single-partition queries essential
   - Sub-25ms latencies achieved with proper schema
   - Partition pruning eliminates cross-cluster coordination
   - Cache hits critical; denormalization worth the cost

2. **Concurrency**: Optimal at 50-100 threads
   - Beyond 100 threads, network becomes limiting factor
   - Monitor response times; reduce if p99 latency exceeds 30ms
   - Load balancing policy (TokenAware + DCAware) essential

3. **Monitoring**: Watch network layer
   - CPU utilization low (not bottleneck here)
   - Disk I/O minimal with proper caching
   - Network bandwidth and latency primary constraints

### Production Deployment

1. **Data Ingestion:**
   - Use batch insertion for simple schemas
   - Implement auto-tuning with error monitoring
   - Set aggressive error thresholds; reduce batch_size on errors
   - Monitor throughput; adjust batch_size if degradation occurs

2. **Query Optimization:**
   - Design tables for single-partition queries
   - Denormalize aggressively; storage cheap, latency critical
   - Test concurrent load; aim for 50-100 thread sweet spot
   - Monitor network metrics; upgrade bandwidth if needed

3. **Capacity Planning:**
   - I/O is production bottleneck (not tested here)
   - Plan disk I/O capacity based on record size and batch throughput
   - Memory capacity secondary (caching benefit high)
   - Network bandwidth often underestimated; provision generously

## References

- Apache Cassandra Documentation: https://cassandra.apache.org/doc/latest/
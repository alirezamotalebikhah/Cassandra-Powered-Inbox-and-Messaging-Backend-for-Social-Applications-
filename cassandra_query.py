

import os
import time
import json
import psutil
import threading
import pandas as pd
from datetime import datetime
from cassandra.cluster import Cluster
from concurrent.futures import ThreadPoolExecutor, as_completed

OUTPUT_DIR = "perf_results"
os.makedirs(OUTPUT_DIR, exist_ok=True)


def timestamp():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def monitor_resources(stop_event, output_file, interval=1.0):
    
    data = []
    while not stop_event.is_set():
        cpu = psutil.cpu_percent(interval=None)
        mem = psutil.virtual_memory().percent
        disk = psutil.disk_io_counters()
        net = psutil.net_io_counters()
        data.append({
            "timestamp": timestamp(),
            "cpu_percent": cpu,
            "memory_percent": mem,
            "disk_read_MB": disk.read_bytes / 1e6,
            "disk_write_MB": disk.write_bytes / 1e6,
            "net_sent_MB": net.bytes_sent / 1e6,
            "net_recv_MB": net.bytes_recv / 1e6
        })
        time.sleep(interval)
    pd.DataFrame(data).to_csv(output_file, index=False)


def cassandra_query_test(concurrency, n_queries=2000):
    
    cluster = Cluster(["127.0.0.1"])
    session = cluster.connect("social_app")

    user_ids = [f"user_{i:08d}" for i in range(100000)]
    query_template = "SELECT * FROM user_inbox WHERE user_id=%s LIMIT 20;"

    latencies = []
    start = time.time()

    def worker(uid):
        t0 = time.time()
        session.execute(query_template, [uid])
        latencies.append((time.time() - t0) * 1000)  # ms

    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker, uid) for uid in user_ids[:n_queries]]
        for _ in as_completed(futures):
            pass

    total_time = time.time() - start
    avg_latency = sum(latencies) / len(latencies)
    throughput = len(latencies) / total_time

    return {
        "concurrency": concurrency,
        "avg_latency_ms": avg_latency,
        "throughput_req_per_sec": throughput,
        "requests": len(latencies),
        "total_time_sec": total_time
    }


def main():
    concurrency_levels = [10, 50, 100]
    n_queries = 2000
    all_results = []

    print(f"[{timestamp()}] Starting Cassandra performance test...\n")

    for conc in concurrency_levels:
        print(f"🚀 Running SELECT load test with {conc} concurrent threads ...")

        
        resource_file = f"{OUTPUT_DIR}/resources_conc_{conc}.csv"
        stop_event = threading.Event()
        monitor_thread = threading.Thread(
            target=monitor_resources, args=(stop_event, resource_file))
        monitor_thread.start()

        
        result = cassandra_query_test(conc, n_queries)
        stop_event.set()
        monitor_thread.join()

        
        all_results.append(result)
        print(f"Done: Avg latency={result['avg_latency_ms']:.2f} ms | "
              f"Throughput={result['throughput_req_per_sec']:.2f} req/s")
        print(f"Resource log saved to: {resource_file}\n")

    
    df = pd.DataFrame(all_results)
    df.to_csv(f"{OUTPUT_DIR}/query_perf.csv", index=False)

    summary = {
        "timestamp": timestamp(),
        "query_results": all_results,
        "resource_logs": [f"resources_conc_{c}.csv" for c in concurrency_levels]
    }
    with open(f"{OUTPUT_DIR}/summary.json", "w") as f:
        json.dump(summary, f, indent=2)

    print("Summary of all tests:")
    print(df)
    print(f"\nAll results saved in: {OUTPUT_DIR}/")


if __name__ == "__main__":
    main()

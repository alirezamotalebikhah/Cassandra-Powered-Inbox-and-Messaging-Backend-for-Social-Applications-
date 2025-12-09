

import csv
import time
import json
import os
import glob
from datetime import datetime
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import TokenAwarePolicy, DCAwareRoundRobinPolicy
from cassandra.query import ConsistencyLevel, BatchStatement, BatchType
from collections import deque
import threading
import concurrent.futures
import numpy as np


CASSANDRA_HOST = '172.17.0.2'
KEYSPACE = 'social_app'
EVENT_DIR = 'event_data'
FOLLOW_DIR = 'follow_data'


BATCH_SIZE_MIN = 30
BATCH_SIZE_MAX = 200
BATCH_SIZE_START = 100

INFLIGHT_MIN = 32
INFLIGHT_MAX = 512
INFLIGHT_START = 192

MAX_WORKERS = 12     
RETRY_ON_ERROR = 2   
MONITOR_WINDOW = 8   
ADJUST_INTERVAL = 4  

RESULTS_PREFIX = 'autotune'


def now_str():
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')


class AutoTuneBatchInserter:
    def __init__(self,
                 cassandra_host=CASSANDRA_HOST,
                 keyspace=KEYSPACE,
                 batch_size=BATCH_SIZE_START,
                 max_inflight=INFLIGHT_START,
                 max_workers=MAX_WORKERS):
        print(f"[{now_str()}] Connecting to Cassandra at {cassandra_host} ...")
        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy()),
            request_timeout=60
        )
        self.cluster = Cluster(
            [cassandra_host],
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
            protocol_version=4,
            connect_timeout=30
        )
        self.session = self.cluster.connect(keyspace)

        
        self.batch_size = int(batch_size)
        self.max_inflight = int(max_inflight)
        self.max_workers = int(max_workers)

        
        self.metrics_lock = threading.Lock()
        self.batch_durations = deque(maxlen=MONITOR_WINDOW)  
        self.recent_batch_counts = deque(maxlen=MONITOR_WINDOW)  
        self.insert_times = deque(maxlen=20000)
        self.errors = []

        
        self.prepare_statements()

        
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers)

        print(f"[{now_str()}] Initialized (batch_size={self.batch_size}, max_inflight={self.max_inflight}, workers={self.max_workers})")

    def prepare_statements(self):
        print(f"[{now_str()}] Preparing statements...")
        self.insert_post = self.session.prepare("""
            INSERT INTO posts (writer_user_id, post_id, created_at, summary, content)
            VALUES (?, ?, ?, ?, ?)
        """)
        self.insert_like = self.session.prepare("""
            INSERT INTO likes (post_id, actor_user_id, writer_user_id, liked_at)
            VALUES (?, ?, ?, ?)
        """)
        self.insert_follower = self.session.prepare("""
            INSERT INTO followers_by_following (following_user_id, follower_user_id)
            VALUES (?, ?)
        """)
        self.insert_following = self.session.prepare("""
            INSERT INTO followings_by_follower (follower_user_id, following_user_id)
            VALUES (?, ?)
        """)
        
        self.insert_post.consistency_level = ConsistencyLevel.ONE
        self.insert_like.consistency_level = ConsistencyLevel.ONE
        self.insert_follower.consistency_level = ConsistencyLevel.ONE
        self.insert_following.consistency_level = ConsistencyLevel.ONE
        print(f"[{now_str()}] Statements prepared.")

    
    def _cass_future_to_concurrent(self, cass_future, expected_count):
        cf = concurrent.futures.Future()
        start = time.time()

        def success(res):
            
            dur = time.time() - start
            with self.metrics_lock:
                self.insert_times.append(dur * 1000.0)  
                self.batch_durations.append(dur)
                self.recent_batch_counts.append(expected_count)
            cf.set_result(expected_count)

        def fail(exc):
            with self.metrics_lock:
                self.errors.append(str(exc))
            cf.set_exception(exc)

        cass_future.add_callbacks(callback=success, errback=fail)
        return cf

    
    def submit_batch_async(self, batch, attempts=RETRY_ON_ERROR):
        try:
            cass_future = self.session.execute_async(batch)
            return self._cass_future_to_concurrent(cass_future, len(batch))
        except Exception as e:
           
            last_exc = e
            for i in range(attempts):
                try:
                    time.sleep(0.1 * (i + 1))
                    cass_future = self.session.execute_async(batch)
                    return self._cass_future_to_concurrent(cass_future, len(batch))
                except Exception as e2:
                    last_exc = e2
            
            f = concurrent.futures.Future()
            with self.metrics_lock:
                self.errors.append(str(last_exc))
            f.set_exception(last_exc)
            return f

    
    def maybe_adjust_tuning(self):
        with self.metrics_lock:
            if len(self.batch_durations) < max(2, ADJUST_INTERVAL):
                return  # not enough info yet
            avg_dur = float(np.mean(self.batch_durations))
            avg_cnt = float(np.mean(self.recent_batch_counts)) if self.recent_batch_counts else float(self.batch_size)
            
            if avg_dur > 0:
                tps = avg_cnt / avg_dur  
            else:
                tps = avg_cnt

            
            if avg_dur > 0.6:  
                
                old_inflight = self.max_inflight
                self.max_inflight = max(INFLIGHT_MIN, int(self.max_inflight * 0.7))
                
                old_batch = self.batch_size
                self.batch_size = max(BATCH_SIZE_MIN, int(self.batch_size * 0.8))
                print(f"[{now_str()}] AutoTune: high batch dur {avg_dur:.3f}s — reduce inflight {old_inflight}->{self.max_inflight}, batch {old_batch}->{self.batch_size}")
            elif avg_dur < 0.08 and self.max_inflight < INFLIGHT_MAX:
                
                old_inflight = self.max_inflight
                self.max_inflight = min(INFLIGHT_MAX, int(self.max_inflight * 1.2) + 1)
                old_batch = self.batch_size
                
                self.batch_size = min(BATCH_SIZE_MAX, int(self.batch_size * 1.05) + 1)
                print(f"[{now_str()}] AutoTune: low batch dur {avg_dur:.3f}s — increase inflight {old_inflight}->{self.max_inflight}, batch {old_batch}->{self.batch_size}")
            else:
                
                pass
            
            self.batch_durations.clear()
            self.recent_batch_counts.clear()

    
    def process_file_stream(self, csv_file, kind='events'):
        total_inserted = 0
        total_batches = 0
        total_errors = 0
        post_count = 0
        like_count = 0

        inflight = set()
        inflight_lock = threading.Lock()

        def submit_and_track(batch, expected_count):
            fut = self.submit_batch_async(batch)
            with inflight_lock:
                inflight.add(fut)
            def on_done(f):
                with inflight_lock:
                    try:
                        inflight.remove(f)
                    except KeyError:
                        pass
            fut.add_done_callback(on_done)
            return fut

        start_file = time.time()
        
        with open(csv_file, 'r', encoding='utf-8') as fh:
            reader = csv.DictReader(fh)
            batch = BatchStatement(batch_type=BatchType.UNLOGGED, consistency_level=ConsistencyLevel.ONE)
            stmt_count = 0
            rows_seen = 0
            completed_since_adjust = 0

            for row in reader:
                rows_seen += 1
                if kind == 'events':
                    acted_at = datetime.strptime(row['acted_at'], '%Y-%m-%d %H:%M:%S')
                    if row['event_type'] == 'post':
                        batch.add(self.insert_post, (
                            row['writer_user_id'], row['post_id'], acted_at,
                            row.get('post_summary', None), row.get('post_content', None)
                        ))
                        post_count += 1
                    else:
                        batch.add(self.insert_like, (
                            row['post_id'], row.get('actor_user_id', None),
                            row.get('writer_user_id', None), acted_at
                        ))
                        like_count += 1
                    stmt_count += 1
                else:
                    batch.add(self.insert_follower, (row['following_user_id'], row['follower_user_id']))
                    batch.add(self.insert_following, (row['follower_user_id'], row['following_user_id']))
                    stmt_count += 2

                
                if stmt_count >= self.batch_size:
                    total_batches += 1
                    
                    while True:
                        with inflight_lock:
                            current_inflight = len(inflight)
                        if current_inflight < self.max_inflight:
                            break
                        
                        done, not_done = concurrent.futures.wait(list(inflight), timeout=0.5, return_when=concurrent.futures.FIRST_COMPLETED)
                        for d in done:
                            try:
                                r = d.result()
                                total_inserted += int(r)
                                completed_since_adjust += 1
                            except Exception as e:
                                total_errors += 1
                                with self.metrics_lock:
                                    self.errors.append(str(e))
                                if total_errors <= 10:
                                    print(f"[{now_str()}] Batch send error (file {os.path.basename(csv_file)}): {e}")

                    
                    submit_and_track(batch, stmt_count)
                    
                    batch = BatchStatement(batch_type=BatchType.UNLOGGED, consistency_level=ConsistencyLevel.ONE)
                    stmt_count = 0

                    
                    if completed_since_adjust >= ADJUST_INTERVAL:
                        self.maybe_adjust_tuning()
                        completed_since_adjust = 0

            
            if stmt_count > 0:
                total_batches += 1
                while True:
                    with inflight_lock:
                        current_inflight = len(inflight)
                    if current_inflight < self.max_inflight:
                        break
                    done, not_done = concurrent.futures.wait(list(inflight), timeout=0.5, return_when=concurrent.futures.FIRST_COMPLETED)
                    for d in done:
                        try:
                            r = d.result()
                            total_inserted += int(r)
                            completed_since_adjust += 1
                        except Exception as e:
                            total_errors += 1
                            with self.metrics_lock:
                                self.errors.append(str(e))
                            if total_errors <= 10:
                                print(f"[{now_str()}] Batch send error (file {os.path.basename(csv_file)}): {e}")
                submit_and_track(batch, stmt_count)

        
        if inflight:
            done, not_done = concurrent.futures.wait(list(inflight), return_when=concurrent.futures.ALL_COMPLETED)
            for d in done:
                try:
                    r = d.result()
                    total_inserted += int(r)
                except Exception as e:
                    total_errors += 1
                    with self.metrics_lock:
                        self.errors.append(str(e))
                    if total_errors <= 10:
                        print(f"[{now_str()}] Batch send error (file {os.path.basename(csv_file)}): {e}")

        duration = time.time() - start_file
        rate = total_inserted / duration if duration > 0 else 0
        print(f"[{now_str()}] File done: {os.path.basename(csv_file)} inserted={total_inserted:,} batches={total_batches:,} errors={total_errors} time={duration:.2f}s rate={rate:.0f} rec/sec (batch_size={self.batch_size} inflight={self.max_inflight})")
        return {
            'inserted': total_inserted,
            'batches': total_batches,
            'errors': total_errors,
            'time': duration,
            'rate': rate,
            'posts': post_count,
            'likes': like_count
        }

    
    def insert_events(self, data_dir=EVENT_DIR, csv_files=None):
        if csv_files is None:
            csv_files = sorted(glob.glob(os.path.join(data_dir, 'events_*.csv')))
        if not csv_files:
            print(f"[{now_str()}] No event files found.")
            return None

        overall_start = time.time()
        totals = {'inserted': 0, 'batches': 0, 'errors': 0, 'posts': 0, 'likes': 0}
        for idx, f in enumerate(csv_files, 1):
            print(f"[{now_str()}] Processing events file {idx}/{len(csv_files)}: {os.path.basename(f)}")
            res = self.process_file_stream(f, kind='events')
            totals['inserted'] += res['inserted']
            totals['batches'] += res['batches']
            totals['errors'] += res['errors']
            totals['posts'] += res.get('posts', 0)
            totals['likes'] += res.get('likes', 0)

        total_time = time.time() - overall_start
        throughput = totals['inserted'] / total_time if total_time > 0 else 0
        result = {
            'data_type': 'events',
            'method': 'batch_autotune',
            'batch_size': self.batch_size,
            'max_inflight': self.max_inflight,
            'total_records': totals['inserted'],
            'posts': totals['posts'],
            'likes': totals['likes'],
            'total_batches': totals['batches'],
            'errors': totals['errors'],
            'total_time_sec': round(total_time, 2),
            'throughput_rec_sec': round(throughput, 2),
            'timestamp': datetime.now().isoformat()
        }
        self._save_results(result, f'{RESULTS_PREFIX}_events')
        self._print_result(result)
        return result

    def insert_followers(self, data_dir=FOLLOW_DIR, csv_files=None):
        if csv_files is None:
            csv_files = sorted(glob.glob(os.path.join(data_dir, 'followers_*.csv')))
        if not csv_files:
            print(f"[{now_str()}] No follower files found.")
            return None

        overall_start = time.time()
        totals = {'inserted': 0, 'batches': 0, 'errors': 0}
        for idx, f in enumerate(csv_files, 1):
            print(f"[{now_str()}] Processing followers file {idx}/{len(csv_files)}: {os.path.basename(f)}")
            res = self.process_file_stream(f, kind='followers')
            totals['inserted'] += res['inserted']
            totals['batches'] += res['batches']
            totals['errors'] += res['errors']

        total_time = time.time() - overall_start
        throughput = totals['inserted'] / total_time if total_time > 0 else 0
        result = {
            'data_type': 'followers',
            'method': 'batch_autotune',
            'batch_size': self.batch_size,
            'max_inflight': self.max_inflight,
            'total_records': totals['inserted'],
            'total_batches': totals['batches'],
            'errors': totals['errors'],
            'total_time_sec': round(total_time, 2),
            'throughput_rec_sec': round(throughput, 2),
            'timestamp': datetime.now().isoformat()
        }
        self._save_results(result, f'{RESULTS_PREFIX}_followers')
        self._print_result(result)
        return result

    def _print_result(self, result):
        print("\n" + "="*60)
        print("RESULTS")
        print("="*60)
        for k, v in result.items():
            print(f"  {k}: {v}")
        print("="*60)

    def _save_results(self, result, prefix):
        json_file = f'{prefix}_results.json'
        csv_file = f'{prefix}_results.csv'
        with open(json_file, 'w', encoding='utf-8') as f:
            json.dump(result, f, indent=2, ensure_ascii=False)
        file_exists = os.path.isfile(csv_file)
        with open(csv_file, 'a', newline='', encoding='utf-8') as f:
            import csv as _csv
            writer = _csv.DictWriter(f, fieldnames=result.keys())
            if not file_exists:
                writer.writeheader()
            writer.writerow(result)
        print(f"[{now_str()}] Saved results -> {json_file}, {csv_file}")

    def close(self):
        try:
            self.cluster.shutdown()
        except Exception:
            pass
        try:
            self.executor.shutdown(wait=False)
        except Exception:
            pass


if __name__ == "__main__":
    print("="*70)
    print("CASSANDRA BATCH INSERT - AUTO-TUNE")
    print("="*70)
    print(f"Host: {CASSANDRA_HOST} | Keyspace: {KEYSPACE}")
    print(f"Start: {now_str()}")
    print("="*70)

    inserter = AutoTuneBatchInserter(
        cassandra_host=CASSANDRA_HOST,
        keyspace=KEYSPACE,
        batch_size=BATCH_SIZE_START,
        max_inflight=INFLIGHT_START,
        max_workers=MAX_WORKERS
    )

    #
    event_files = sorted(glob.glob(os.path.join(EVENT_DIR, 'events_*.csv')))
    if event_files:
        inserter.insert_events(csv_files=event_files)

    
    follower_files = sorted(glob.glob(os.path.join(FOLLOW_DIR, 'followers_*.csv')))
    if follower_files:
        inserter.insert_followers(csv_files=follower_files)

    inserter.close()
    print(f"[{now_str()}] Finished.")

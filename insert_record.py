'''
for test insert this
python3 insert_record.py --mode test
for full insert , used this:
python3 insert_record.py --mode main
'''
import csv
import time
import json
import os
import glob
from datetime import datetime
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import TokenAwarePolicy, DCAwareRoundRobinPolicy
from cassandra.query import ConsistencyLevel
import numpy as np
from collections import deque
import threading
import sys


class RecordByRecordInsert:
    def __init__(self, cassandra_host='127.0.0.1', keyspace='instagram', concurrency=100):
        
        print(f"Connecting to Cassandra at {cassandra_host}...")
        
        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy()),
            request_timeout=30
        )
        
        self.cluster = Cluster(
            [cassandra_host],
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
            protocol_version=4,
            connect_timeout=30
        )
        self.session = self.cluster.connect(keyspace)
        self.concurrency = concurrency
        
        self.prepare_statements()
        
        self.metrics = {
            'insert_times': deque(maxlen=10000),
            'errors': []
        }
        
        self.lock = threading.Lock()
        
    def prepare_statements(self):
        print("Preparing statements...")
        
        self.insert_post = self.session.prepare("""
            INSERT INTO posts (writer_user_id, post_id, created_at, summary, content)
            VALUES (?, ?, ?, ?, ?)
        """)
        self.insert_post.consistency_level = ConsistencyLevel.ONE
        
        self.insert_like = self.session.prepare("""
            INSERT INTO likes (post_id, actor_user_id, writer_user_id, liked_at)
            VALUES (?, ?, ?, ?)
        """)
        self.insert_like.consistency_level = ConsistencyLevel.ONE
        
        self.insert_follower = self.session.prepare("""
            INSERT INTO followers_by_following (following_user_id, follower_user_id)
            VALUES (?, ?)
        """)
        self.insert_follower.consistency_level = ConsistencyLevel.ONE
        
        self.insert_following = self.session.prepare("""
            INSERT INTO followings_by_follower (follower_user_id, following_user_id)
            VALUES (?, ?)
        """)
        self.insert_following.consistency_level = ConsistencyLevel.ONE
        
        print("All statements prepared successfully")
        
    def insert_events(self, data_dir='event_data', csv_files=None):
        if csv_files is None:
            csv_files = sorted(glob.glob(os.path.join(data_dir, 'events_*.csv')))
        else:
            csv_files = [f for f in csv_files if os.path.exists(f)]
        
        print("\n" + "="*70)
        print("INSERTING EVENTS (Posts & Likes)")
        print("="*70)
        
        if not csv_files:
            print(f"ERROR: No CSV files found in {data_dir}")
            return None
        
        print(f"Found {len(csv_files)} event CSV files")
    
        
        start_time = time.time()
        total_inserted = 0
        post_count = 0
        like_count = 0
        error_count = 0
        pending_futures = []
        
        for file_idx, csv_file in enumerate(csv_files, 1):
            print(f"\nProcessing file {file_idx}/{len(csv_files)}: {os.path.basename(csv_file)}")
            
            try:
                with open(csv_file, 'r', encoding='utf-8') as f:
                    reader = csv.DictReader(f)
                    
                    for row in reader:
                        insert_start = time.time()
                        
                        try:
                            event_type = row['event_type']
                            acted_at = datetime.strptime(row['acted_at'], '%Y-%m-%d %H:%M:%S')
                            
                            if event_type == 'post':
                                future = self.session.execute_async(self.insert_post, (
                                    row['writer_user_id'], row['post_id'], acted_at,
                                    row['post_summary'], row['post_content']
                                ))
                                post_count += 1
                            else:
                                future = self.session.execute_async(self.insert_like, (
                                    row['post_id'], row['actor_user_id'],
                                    row['writer_user_id'], acted_at
                                ))
                                like_count += 1
                            
                            pending_futures.append((future, insert_start))
                            total_inserted += 1
                            
                            if len(pending_futures) >= self.concurrency:
                                self._process_futures(pending_futures)
                                pending_futures = []
                            
                            if total_inserted % 50000 == 0:
                                elapsed = time.time() - start_time
                                rate = total_inserted / elapsed
                                print(f"  Progress: {total_inserted:,} | Rate: {rate:.0f} rec/sec")
                            
                        except Exception as e:
                            error_count += 1
                            if error_count <= 10:
                                print(f"  Error at record {total_inserted}: {e}")
                
            except Exception as e:
                print(f"ERROR reading file {csv_file}: {e}")
                continue
        
        if pending_futures:
            print("\nProcessing remaining futures...")
            self._process_futures(pending_futures)
        
        end_time = time.time()
        total_time = end_time - start_time
        throughput = total_inserted / total_time if total_time > 0 else 0
        
        insert_times_list = list(self.metrics['insert_times'])
        
        result = {
            'data_type': 'events',
            'method': 'async_record_by_record',
            'concurrency': self.concurrency,
            'total_records': total_inserted,
            'posts': post_count,
            'likes': like_count,
            'errors': error_count,
            'total_time_sec': round(total_time, 2),
            'total_time_hours': round(total_time / 3600, 2),
            'throughput_rec_sec': round(throughput, 2),
            'avg_latency_ms': round(np.mean(insert_times_list), 2) if insert_times_list else 0,
            'p50_latency_ms': round(np.percentile(insert_times_list, 50), 2) if insert_times_list else 0,
            'p95_latency_ms': round(np.percentile(insert_times_list, 95), 2) if insert_times_list else 0,
            'p99_latency_ms': round(np.percentile(insert_times_list, 99), 2) if insert_times_list else 0,
            'timestamp': datetime.now().isoformat()
        }
        
        return result
    
    def insert_followers(self, data_dir='follow_data', csv_files=None):
        if csv_files is None:
            csv_files = sorted(glob.glob(os.path.join(data_dir, 'followers_*.csv')))
        else:
            csv_files = [f for f in csv_files if os.path.exists(f)]
        
        print("\n" + "="*70)
        print("INSERTING FOLLOWERS")
        print("="*70)
        
        if not csv_files:
            print(f"ERROR: No CSV files found in {data_dir}")
            return None
        
        print(f"Found {len(csv_files)} follower CSV files")
    
    
        
        self.metrics = {
            'insert_times': deque(maxlen=10000),
            'errors': []
        }
        
        start_time = time.time()
        total_inserted = 0
        error_count = 0
        pending_futures = []
        
        for file_idx, csv_file in enumerate(csv_files, 1):
            print(f"\nProcessing file {file_idx}/{len(csv_files)}: {os.path.basename(csv_file)}")
            
            try:
                with open(csv_file, 'r', encoding='utf-8') as f:
                    reader = csv.DictReader(f)
                    
                    for row in reader:
                        insert_start = time.time()
                        
                        try:
                            future1 = self.session.execute_async(self.insert_follower, (
                                row['following_user_id'], row['follower_user_id']
                            ))
                            
                            future2 = self.session.execute_async(self.insert_following, (
                                row['follower_user_id'], row['following_user_id']
                            ))
                            
                            pending_futures.append((future1, insert_start))
                            pending_futures.append((future2, insert_start))
                            total_inserted += 1
                            
                            if len(pending_futures) >= self.concurrency * 2:
                                self._process_futures(pending_futures)
                                pending_futures = []
                            
                            if total_inserted % 50000 == 0:
                                elapsed = time.time() - start_time
                                rate = total_inserted / elapsed
                                print(f"  Progress: {total_inserted:,} | Rate: {rate:.0f} relations/sec")
                            
                        except Exception as e:
                            error_count += 1
                            if error_count <= 10:
                                print(f"  Error at record {total_inserted}: {e}")
                
            except Exception as e:
                print(f"ERROR reading file {csv_file}: {e}")
                continue
        
        if pending_futures:
            print("\nProcessing remaining futures...")
            self._process_futures(pending_futures)
        
        end_time = time.time()
        total_time = end_time - start_time
        throughput = total_inserted / total_time if total_time > 0 else 0
        
        insert_times_list = list(self.metrics['insert_times'])
        
        result = {
            'data_type': 'followers',
            'method': 'async_record_by_record',
            'concurrency': self.concurrency,
            'total_records': total_inserted,
            'errors': error_count,
            'total_time_sec': round(total_time, 2),
            'total_time_hours': round(total_time / 3600, 2),
            'throughput_rec_sec': round(throughput, 2),
            'avg_latency_ms': round(np.mean(insert_times_list), 2) if insert_times_list else 0,
            'p50_latency_ms': round(np.percentile(insert_times_list, 50), 2) if insert_times_list else 0,
            'p95_latency_ms': round(np.percentile(insert_times_list, 95), 2) if insert_times_list else 0,
            'p99_latency_ms': round(np.percentile(insert_times_list, 99), 2) if insert_times_list else 0,
            'timestamp': datetime.now().isoformat()
        }
        
        return result
    
    def _process_futures(self, futures):
        for future, insert_start in futures:
            try:
                future.result()
                insert_time_ms = (time.time() - insert_start) * 1000
                with self.lock:
                    self.metrics['insert_times'].append(insert_time_ms)
            except Exception as e:
                with self.lock:
                    self.metrics['errors'].append(str(e))
    
    def _print_result(self, result):
        print("\n" + "="*70)
        print("RESULTS")
        print("="*70)
        for key, value in result.items():
            if isinstance(value, (int, float)) and key != 'timestamp':
                if isinstance(value, float):
                    print(f"  {key}: {value:.2f}")
                else:
                    print(f"  {key}: {value:,}")
            else:
                print(f"  {key}: {value}")
        print("="*70)
    
    def _save_results(self, result, prefix=''):
        json_file = f'{prefix}_record_results.json'
        csv_file = f'{prefix}_record_results.csv'
        
        with open(json_file, 'w', encoding='utf-8') as f:
            json.dump(result, f, indent=2, ensure_ascii=False)
        
        file_exists = os.path.isfile(csv_file)
        with open(csv_file, 'a', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=result.keys())
            if not file_exists:
                writer.writeheader()
            writer.writerow(result)
        
        print(f"\nResults saved to: {json_file} and {csv_file}")
    
    def close(self):
        self.cluster.shutdown()

import argparse
import argparse

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Cassandra Bulk Insert with Test & Prediction")
    parser.add_argument('--mode', choices=['main', 'test'], default='main',
                        help='main: full load, test: insert 2+2 files + predict full run')
    args = parser.parse_args()

    cassandra_host = '172.17.0.2'
    event_dir = 'event_data'
    follow_dir = 'follow_data'

    print("="*70)
    print("CASSANDRA RECORD-BY-RECORD INSERT")
    print("="*70)
    print(f"Mode: {args.mode.upper()}")
    print(f"Cassandra Host: {cassandra_host}")
    print(f"Event Data Dir: {event_dir}")
    print(f"Follow Data Dir: {follow_dir}")
    print(f"Start Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)

    inserter = RecordByRecordInsert(cassandra_host=cassandra_host, concurrency=100)

    
    all_event_files = sorted(glob.glob(os.path.join(event_dir, 'events_*.csv')))
    all_follow_files = sorted(glob.glob(os.path.join(follow_dir, 'followers_*.csv')))

    if args.mode == 'test':
        event_files = all_event_files[:2]
        follow_files = all_follow_files[:2]
        print(f"TEST MODE: Inserting {len(event_files)} event files + {len(follow_files)} follower files")
    else:
        event_files = all_event_files
        follow_files = all_follow_files
        print(f"MAIN MODE: Inserting {len(event_files)} event files + {len(follow_files)} follower files")

    
    events_result = None
    if event_files:
        print(f"\nINSERTING {len(event_files)} EVENT FILES...")
        for f in event_files:
            print(f"  → {os.path.basename(f)}")
        events_result = inserter.insert_events(data_dir=event_dir, csv_files=event_files)

    
    followers_result = None
    if follow_files:
        print(f"\nINSERTING {len(follow_files)} FOLLOWER FILES...")
        for f in follow_files:
            print(f"  → {os.path.basename(f)}")
        followers_result = inserter.insert_followers(data_dir=follow_dir, csv_files=follow_files)

    
    if args.mode == 'test' and events_result and followers_result:
        total_event_files = len(all_event_files)
        total_follow_files = len(all_follow_files)

        
        sample_event_time = events_result['total_time_sec']
        sample_follow_time = followers_result['total_time_sec']

        
        pred_event_records = events_result['total_records'] * (total_event_files / len(event_files))
        pred_follow_records = followers_result['total_records'] * (total_follow_files / len(follow_files))

        pred_event_time = sample_event_time * (total_event_files / len(event_files))
        pred_follow_time = sample_follow_time * (total_follow_files / len(follow_files))

        pred_events = events_result.copy()
        pred_events.update({
            'total_records': int(pred_event_records),
            'total_time_sec': round(pred_event_time, 2),
            'total_time_hours': round(pred_event_time / 3600, 2),
            'throughput_rec_sec': round(pred_event_records / pred_event_time, 2),
            'data_type': 'events (predicted)',
            'method': 'async_record_by_record (scaled)',
            'timestamp': datetime.now().isoformat()
        })

        pred_followers = followers_result.copy()
        pred_followers.update({
            'total_records': int(pred_follow_records),
            'total_time_sec': round(pred_follow_time, 2),
            'total_time_hours': round(pred_follow_time / 3600, 2),
            'throughput_rec_sec': round(pred_follow_records / pred_follow_time, 2),
            'data_type': 'followers (predicted)',
            'method': 'async_record_by_record (scaled)',
            'timestamp': datetime.now().isoformat()
        })

        print("\n" + "="*70)
        print("FULL LOAD PREDICTION (based on real insert of 2+2 files)")
        print("="*70)
        print(f"  Event files: {len(event_files)} → {total_event_files}")
        print(f"    Records: {events_result['total_records']:,} → {int(pred_event_records):,}")
        print(f"    Time: {sample_event_time/60:.1f} min → {pred_event_time/60:.1f} min")
        print(f"    Throughput: {events_result['throughput_rec_sec']:.0f} → {pred_events['throughput_rec_sec']:.0f} rec/sec")
        print(f"  Follower files: {len(follow_files)} → {total_follow_files}")
        print(f"    Records: {followers_result['total_records']:,} → {int(pred_follow_records):,}")
        print(f"    Time: {sample_follow_time/60:.1f} min → {pred_follow_time/60:.1f} min")
        print(f"  TOTAL PREDICTED TIME: {(pred_event_time + pred_follow_time)/3600:.2f} hours")
        print("="*70)

        
        final_result = {
            'mode': 'test_with_full_prediction',
            'sample_event_files': len(event_files),
            'sample_follower_files': len(follow_files),
            'sample_event_records': events_result['total_records'],
            'sample_follower_records': followers_result['total_records'],
            'predicted_event_records': int(pred_event_records),
            'predicted_follower_records': int(pred_follow_records),
            'predicted_event_time_min': round(pred_event_time/60, 1),
            'predicted_follow_time_min': round(pred_follow_time/60, 1),
            'predicted_total_hours': round((pred_event_time + pred_follow_time)/3600, 2),
            'predicted_event_throughput': round(pred_events['throughput_rec_sec']),
            'predicted_follower_throughput': round(pred_followers['throughput_rec_sec']),
            'timestamp': datetime.now().isoformat()
        }
        with open('test_full_prediction.csv', 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=final_result.keys())
            writer.writeheader()
            writer.writerow(final_result)
        print("Full prediction saved to: test_full_prediction.csv")

    
    if events_result:
        inserter._print_result(events_result)
        inserter._save_results(events_result, prefix='events')
    if followers_result:
        inserter._print_result(followers_result)
        inserter._save_results(followers_result, prefix='followers')

    inserter.close()
    print(f"\nEnd Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)
import csv
import random
import uuid
import os
from datetime import datetime, timedelta

# --- CONFIG ---
NUM_USERS = 1000_000
TOTAL_EVENTS = 100_000_000
POST_RATIO = 0.1
LIKE_RATIO = 0.9
SHARD_SIZE = 1_000_000  # number of events per CSV file
OUTPUT_DIR = "event_data"

# Simple fake text pools
SUMMARIES = [
    "Great day!", "New post!", "Enjoying life!", "Hello world!", "Check this out!",
    "Just chilling", "Having fun!", "Good vibes only", "Another adventure", "So excited!"
]
CONTENTS = [
    "Lorem ipsum dolor sit amet.", "Had an amazing time today.",
    "Just sharing some thoughts.", "Feeling grateful.", "Back to work!",
    "Coffee and code ☕", "Exploring new places.", "Weekend mood 😎",
    "Can't believe this happened!", "Stay positive!"
]

os.makedirs(OUTPUT_DIR, exist_ok=True)

def random_user_id():
    return f"user_{random.randint(1, NUM_USERS):08d}"

def random_timestamp():
    now = datetime.now()
    delta = timedelta(days=random.randint(0, 30), seconds=random.randint(0, 86400))
    return (now - delta).strftime("%Y-%m-%d %H:%M:%S")

def generate_post_event():
    actor = random_user_id()
    post_id = f"post_{uuid.uuid4().hex[:12]}"
    summary = random.choice(SUMMARIES)
    content = random.choice(CONTENTS)
    acted_at = random_timestamp()
    return {
        "event_type": "post",
        "acted_at": acted_at,
        "actor_user_id": actor,
        "post_id": post_id,
        "writer_user_id": actor,
        "post_summary": summary,
        "post_content": content
    }

def generate_like_event(existing_posts):
    post = random.choice(existing_posts)
    actor = random_user_id()
    while actor == post["writer_user_id"]:
        actor = random_user_id()
    acted_at = random_timestamp()
    return {
        "event_type": "like",
        "acted_at": acted_at,
        "actor_user_id": actor,
        "post_id": post["post_id"],
        "writer_user_id": post["writer_user_id"],
        "post_summary": post["post_summary"],
        "post_content": post["post_content"]
    }

def write_events_to_csv(events, shard_index):
    filename = os.path.join(OUTPUT_DIR, f"events_{shard_index:04d}.csv")
    with open(filename, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "event_type", "acted_at", "actor_user_id",
            "post_id", "writer_user_id", "post_summary", "post_content"
        ])
        writer.writeheader()
        writer.writerows(events)
    print(f"✅ Wrote {len(events):,} events to {filename}")

def main():
    total_posts = int(TOTAL_EVENTS * POST_RATIO)
    total_likes = TOTAL_EVENTS - total_posts
    existing_posts = []

    shard_index = 0
    events_in_shard = []

    for i in range(1, TOTAL_EVENTS + 1):
        if i <= total_posts:
            event = generate_post_event()
            existing_posts.append(event)
        else:
            if not existing_posts:
                continue  # no posts yet
            event = generate_like_event(existing_posts)

        events_in_shard.append(event)

        # Write shard periodically
        if len(events_in_shard) >= SHARD_SIZE or i == TOTAL_EVENTS:
            write_events_to_csv(events_in_shard, shard_index)
            shard_index += 1
            events_in_shard = []

if __name__ == "__main__":
    main()


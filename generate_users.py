import csv
import random
import os

# --- Config ---
#NUM_USERS = 100_000_000       # 100M
NUM_USERS = 1000_000       # 100M
MIN_FOLLOWS = 2
MAX_FOLLOWS = 50
OUTPUT_DIR = "follow_data"
SHARD_SIZE = 1000        # users per CSV shard (adjust as needed)

os.makedirs(OUTPUT_DIR, exist_ok=True)

def generate_user_id(n):
    return f"user_{n:08d}"

def generate_follows_for_user(user_id, num_users):
    num_follows = random.randint(MIN_FOLLOWS, MAX_FOLLOWS)
    followings = set()
    while len(followings) < num_follows:
        f = random.randint(1, num_users)
        if f != int(user_id.split('_')[1]):  # no self-follow
            followings.add(f)
    return [generate_user_id(fid) for fid in followings]

def write_follow_data(start_user, end_user, num_users, shard_index):
    filename = os.path.join(OUTPUT_DIR, f"followers_{shard_index:04d}.csv")
    with open(filename, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["follower_user_id", "following_user_id"])
        for uid in range(start_user, end_user + 1):
            user_id = generate_user_id(uid)
            for following in generate_follows_for_user(user_id, num_users):
                writer.writerow([user_id, following])
    print(f"✅ Shard {shard_index} written: users {start_user}–{end_user}")

def main():
    shard_index = 0
    for start in range(1, NUM_USERS + 1, SHARD_SIZE):
        end = min(start + SHARD_SIZE - 1, NUM_USERS)
        write_follow_data(start, end, NUM_USERS, shard_index)
        shard_index += 1

if __name__ == "__main__":
    main()


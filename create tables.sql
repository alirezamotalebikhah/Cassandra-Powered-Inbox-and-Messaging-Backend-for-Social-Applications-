cqlsh> CREATE KEYSPACE social_app WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
cqlsh> USE social_app ;
cqlsh:social_app> CREATE TABLE IF NOT EXISTS users (
              ...     user_id TEXT PRIMARY KEY,
              ...     name TEXT
              ... );
cqlsh:social_app> CREATE TABLE IF NOT EXISTS followers_by_following (
              ...     following_user_id TEXT,
              ...     follower_user_id TEXT,
              ...     PRIMARY KEY (following_user_id, follower_user_id)
              ... ) WITH CLUSTERING ORDER BY (follower_user_id ASC);
cqlsh:social_app> CREATE TABLE IF NOT EXISTS followings_by_follower (
              ...     follower_user_id TEXT,
              ...     following_user_id TEXT,
              ...     PRIMARY KEY (follower_user_id, following_user_id)
              ... ) WITH CLUSTERING ORDER BY (following_user_id ASC);
cqlsh:social_app> CREATE TABLE IF NOT EXISTS posts (
              ...     writer_user_id TEXT,
              ...     post_id TEXT,
              ...     created_at TIMESTAMP,
              ...     summary TEXT,
              ...     content TEXT,
              ...     PRIMARY KEY (writer_user_id, created_at, post_id)
              ... ) WITH CLUSTERING ORDER BY (created_at DESC);
cqlsh:social_app> CREATE TABLE IF NOT EXISTS likes (
              ...     post_id TEXT,
              ...     actor_user_id TEXT,
              ...     writer_user_id TEXT,
              ...     liked_at TIMESTAMP,
              ...     PRIMARY KEY (post_id, actor_user_id)
              ... ) WITH CLUSTERING ORDER BY (actor_user_id ASC);
cqlsh:social_app> CREATE TABLE IF NOT EXISTS user_inbox (
              ...     user_id TEXT,
              ...     acted_at TIMESTAMP,
              ...     action_type TEXT,         -- 'post' یا 'like'
              ...     actor_user_id TEXT,
              ...     post_id TEXT,
              ...     writer_user_id TEXT,
              ...     post_summary TEXT,
              ...     PRIMARY KEY (user_id, acted_at)
              ... ) WITH CLUSTERING ORDER BY (acted_at DESC)
              ...   AND default_time_to_live = 2592000;  -- داده‌ها بعد از 30 روز حذف می‌شن
cqlsh:social_app> DESC TABLEs;

followers_by_following  followings_by_follower  likes  posts  user_inbox  users

cqlsh:social_app> 

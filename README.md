Written in Go with timeline caching (Redis, split across 8 instances), replicated storage (Cassandra and MySQL), Kafka for delivering posts to feeds, and solving the dual-write problem so every post reaches feeds with no loss or duplicates. Inspired by Twitter's architecture.

## Caching

Opening a feed without caching means looking up every account the user follows and fetching each one's latest post from the database. With about 150 follows, that's 150 lookups every time someone opens the app. My tests showed that this couldn't handle even 500 reads per second on my fat 24 core PC.

Timeline caching fixes this. When someone posts, the post is copied into each follower's feed, so opening a feed is a single read. The post is also saved to the database for long-term storage. Kafka spreads this delivery work across several consumers so posts reach feeds faster.

The common advice is that celebrities break this "fan-out on write" approach, since one post has to be copied into millions of feeds, which takes a long time and blocks other posts in Kafka. I tested whether that's actually a problem: 10K posts, including one from an account with 10M followers, reached all feeds in 12 seconds, while the cache CPU stayed about 32.5% busy on average. At this size, celebrities don't need special handling. It would only start to matter for the handful of accounts with 100M+ followers, where one post would take about 2 minutes at this rate. The textbook solution is a regular cache: store each celebrity account's latest post in a separate cache and gather those posts in one trip. You could also split the celebrity's fan-out into multiple parts handled by different consumers.

Another caching technique is user based caching. Everyone's latest posts are stored in separate keys and are gathered on feed reads. But this takes more effort to query because you're looking up 150 keys and that puts more load on the cache. Sharding doesn't fix it neatly because each feed load still has to touch nearly every shard to gather posts from different users and put together a timeline. What does fix it is replication, since reads get spread across the replicas. I think this is how Linkedin and Facebook make their feeds work.

I encountered another bottleneck: At 10M users, feed loads slowed from 11 ms to 69 ms (p99) because MySQL's memory buffer was only 128 MB while its tables were 3 GB, so lookups kept going to disk. Raising the buffer to 4 GB brought feed loads back to 11 ms.

## Data Structures

Both a B-tree and an LSM tree are data structures that store data on disk while keeping a copy of the latest data in memory. The difference is how they store data on disk, and that produces strengths and weaknesses.

An LSM tree isn't fully ordered. It's split into chunks called SSTables, and each chunk is ordered. A B-tree is fully ordered.

So under heavy writing, an LSM tree is faster: it just writes its in-memory data (the memtable) out as a new SSTable, while a B-tree has to carefully slot each entry into place. B-trees are faster for reading old data in long stretches, because everything is in order.

Posts are stored in Cassandra, which uses LSM trees. Posting happens constantly and should feel fast to users, while reading old posts from the database is rare, mostly when someone opens a profile. A Kafka-style append-only log would be the worst option here, because its keys aren't sorted at all.

User data, meaning accounts and follows, is stored in MySQL, which uses B-trees. These reads need to be fast, because delivering posts means fetching the poster's followers and follower count frequently. I used a secondary index to find a user's followers quickly, at the cost of extra storage (another B-tree) and slower writes. I also added a follower-count column to check quickly whether someone is a celebrity. Call it a cache, call it denormalization.

## Replication

To prevent data loss, both posts and user data are replicated, so if one database dies, the others act as backups.

For posts, the nodes are leaderless. Writes go to all replicas at once, and the database can accept many writes at the same time, which keeps posting fast for users. Cassandra repairs and reconciles the copies in the background using a technique called anti-entropy, which Twitter calls Replica Reconciliation in its custom Manhattan database.

User data has a constraint: two users can't sign up with the same email or username. On a leaderless setup, two replicas could accept conflicting signups at the same time, leaving two accounts with the same username. A recovering node might also accept or reject a username when it shouldn't. The simple fix is sending all writes one by one through a single leader that checks for duplicates, using a write quorum so each write is saved on more than one node in case the leader fails, and making sure a newly picked leader has every committed write before it accepts reads and writes. This is leader-based Paxos, which MySQL provides as Group Replication, and it prevents invalid signups. In addition to consistency, the other benefit is read speed because reads can trust the leader since it's always up to date, unlike a leaderless setup that has to check several replicas to guarantee up to date information. There are two costs: signups only go through while a majority of nodes are up (availability), and writes are slower because each one goes through the leader to the other nodes before it's confirmed, and the nodes also pause during a leader election.

## Exactly-Once Deliveries

Imagine a post reaches the database, the server dies before sending to the cache, and the post never reaches followers' feeds. A guy might break up with his girlfriend because she didn't see or like his post! The goal is that if a post reaches the database, it should also reach the feeds. Within one database, a transaction handles that, but this system is spread across several, and no simple command makes writes to all of them succeed or fail together. This is the dual-write problem, and I solved it with an outbox: the post and its delivery message are saved to the database in one transaction, and the database forwards the message to Kafka by polling in the background.

Duplicates can still happen: a Cassandra node can lag behind on deletes, the poller can send a post, die before deleting, and resend on revival, or two Kafka consumers can briefly process the same partition. A Redis sorted set would drop duplicates, but it uses much more memory than a list. Instead, each feed keeps a few extra spots so duplicates don't push out real posts, and duplicates are removed when the feed is read.

The same method works for deletions. Because we don't want to hunt down each follower's timeline and delete the right post, we can simply send a tombstone in the same outbox-fan-out manner and reading a timeline processes the deletion.

## Results

10M users and 1 celebrity, followed by all 10M users. The first 10,000 users also follow 150 regular users each, for 11.5M follows in total. Everything ran on my fat PC with 24 cores and 24GB ram allocated to WSL.

Both read and write scaling tests measure capacity. When the hardware can't process and return requests as fast as they come in, they build up in a buffer, and response times keep growing for as long as the traffic continues. Each fix below removed one bottleneck, and the limit moved to the next one.

### Feed Refreshes

I simulated people posting 1,000 times a second, and at the same time sent feed refreshes at a steady rate for 10 seconds, without waiting for earlier ones to finish. I raised the rate until each version took a little bit longer than 10 seconds to answer them all, meaning requests had started building up, and that was past what the system could handle.

| Strategy | Most feed refreshes/s before load times grew uncontrollably |
|---|---|
| No Caching (build each feed from the database) | 500 |
| Timeline Caching | 9,000 (**18x**) |

Without caching, the database was the bottleneck, since each feed refresh is about 450 reads in Cassandra (150 x 3 nodes). Timeline caching removed it: a feed refresh becomes one read from Redis, light enough that each of the 8 Redis instances stayed about 5% busy. The bottleneck then became the API, which packages and sends each feed, and it used up the PC.

| Feed refreshes/s | No Caching p99 | Timeline Caching p99 |
|---|---|---|
| 500 | 30.76 ms | 2.14 ms |
| 750 | 4.55 s | 4.67 ms |
| 1,000 | 11.00 s | 10.79 ms |
| 1,500 | 20.35 s | 4.70 ms |
| 2,000 | 30.83 s | 16.18 ms |
| 5,000 | 85.98 s | 885.71 ms |

The database's times past 500 feed refreshes/s aren't a ceiling. They're how far behind it got in 10 seconds, and longer traffic would make them worse. 85 seconds is crazy. That's slower than how fast Avengers: Doomsday was spoiled for me.

### Posting

I measured how fast a backlog of posts got delivered into followers' feeds, with 150 followers per user. That rate is the most posting the app can take before deliveries start building up.

| Setup | Posts delivered/s |
|---|---|
| 1 consumer | 1,903 |
| 4 consumers | 4,425 (**2.3x**) |
| 8 consumers | 4,720 (**2.5x**) |
| 8 consumers + 4 Redis instances | 7,231 (**3.8x**) |
| 8 consumers + 8 Redis instances | 8,471 (**4.5x**) |

With 1 consumer, the consumer was the bottleneck. With 8 consumers, Redis became the bottleneck because each Redis instance has only one usable core, which was maxed out. Splitting Redis into 8 instances removed that, and the consumers became the bottleneck again. Yes, writing is much more taxing on Redis than reading is.

### User Data

Testing a secondary index to fetch a list of followers given a user, and testing a separate column to quickly get follower count to check if a user is a celebrity.

...with 10M users, 11.5M follows, and the follows table fully in MySQL's memory buffer, the way Twitter kept its follower data in memory:

| Query | Bad Schema | Good Schema | Speedup |
|---|---|---|---|
| Fetch a user's followers | 748 ms | 0.11 ms | ~7,000x |
| Check if someone is a celebrity | 746 ms | 0.10 ms | ~7,400x |

Without the secondary index or the denormalization, both queries have to go through nearly the whole follows table. This also matters for capacity: at 0.75 s per query, the 24 cores could only handle about 30 lookups a second, while at 0.1 ms they can handle thousands.

Reading from disk instead, before the table was in memory, the slow queries took 5.9 s and 3.0 s, while the fast ones still stayed under 1 ms.

## To Setup and Run

On Linux, install [Go](https://go.dev/dl/), Java 17 (through your package manager, e.g. `sudo apt install openjdk-17-jdk-headless`), [Redis](https://redis.io/downloads/), [MySQL 8.4](https://dev.mysql.com/downloads/mysql/), [Kafka 4.3](https://kafka.apache.org/downloads), and [Cassandra 5.0](https://cassandra.apache.org/_/download.html) with their `bin` folders on your `PATH`. Then run `./start.sh` from the project folder. It starts Redis as 8 instances linked into one cluster. It also gives MySQL's primary node a 4 GB memory buffer, since the default 128 MB can't hold the tables at 10M users.

To stop, run `./stop.sh`. Stopping doesn't delete the stored post and user data.

Both start and stop take around a minute.

I used ghz to send requests to a gRPC API that runs the benchmarks.

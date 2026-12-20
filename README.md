Written in Go with timeline caching (Redis, split across 8 instances), replicated storage (Cassandra and MySQL), Kafka for delivering posts to feeds, and an outbox so every post reaches feeds with no loss or duplicates. Inspired by Twitter's architecture.

## Caching

Opening a feed without caching means looking up every account the user follows and fetching each one's latest post from the database. With about 150 follows, that's 150 lookups every time someone opens the app. Each post is also stored on 3 database nodes and every lookup checks all 3, so one feed refresh is about 450 reads.

Timeline caching fixes this. When someone posts, the post is copied into each follower's feed in Redis, so opening a feed is a single read. The post is also saved to the database for long-term storage. Kafka spreads this delivery work across several consumers so posts reach feeds faster.

The common advice is that celebrities break this approach, since one post has to be copied into millions of feeds. So the code can also store celebrity posts once in a separate cache and merge them into feeds when they're opened. I tested whether that's actually needed: 10K posts, including one from an account with 10M followers, reached all feeds in 12 seconds, while Redis stayed about 32% busy on average. At this size, celebrities don't need special handling. It would only start to matter for the handful of accounts with 100M+ followers, where one post would take about 2 minutes at this rate, and even then, splitting that post's writes across more workers and Redis instances would bring it down.

Another option is a regular cache: store each account's latest post in Redis and gather all ~150 when a feed is opened. In my tests, this overloaded Redis under heavy reading. Splitting Redis into more instances doesn't fix it, because each feed load still touches nearly every instance, so the work per instance doesn't drop. Adding copies of each instance does fix it, since reads get spread across the copies. So it can work too, it just takes many more requests per feed load.

At 10M users, feed loads slowed from 11 ms to 69 ms (p99) because MySQL's memory buffer was only 128 MB while its tables were 3 GB, so lookups kept going to disk. Raising the buffer to 4 GB brought feed loads back to 11 ms.

## Data Structures

Both a B-tree and an LSM tree are data structures that store data on disk while keeping a copy of the latest data in memory. The difference is how they store data on disk.
- Writing: An LSM tree isn't fully ordered. It's split into chunks called SSTables, and each chunk is ordered. A B-tree is fully ordered. So under heavy writing, an LSM tree is faster: it just writes its in-memory data (the memtable) out as a new SSTable, while a B-tree has to carefully slot each entry into place.
- Reading: B-trees are faster for reading old data in long stretches, because everything is in order.

Posts are stored in Cassandra, which uses LSM trees. Posting happens constantly and should feel fast to users, while reading old posts from the database is rare, mostly when someone opens a profile. A Kafka-style append-only log would be the worst option here, because its keys aren't sorted at all.

User data, meaning accounts and follows, is stored in MySQL, which uses B-trees. These reads need to be fast, because delivering a post means fetching the poster's followers and follower count. I used a secondary index to find a user's followers quickly, at the cost of extra storage (another B-tree) and slower writes. I also added a follower-count column to check quickly whether someone is a celebrity.

## Replication

To prevent data loss, both posts and user data are replicated, so if one database dies, the others act as backups.

For posts, the nodes are leaderless. Writes go to all replicas at once, and the database can accept many writes at the same time, which keeps posting fast for users. Cassandra repairs and reconciles the copies in the background using a technique called anti-entropy, which Twitter calls Replica Reconciliation in its Manhattan database.

User data has a constraint: two users can't sign up with the same email or username. On a leaderless setup, two replicas could accept conflicting signups at the same time, leaving two accounts with the same username. A recovering node might also accept or reject a username when it shouldn't. The simple fix is sending all writes one by one through a single leader that checks for duplicates, using a write quorum so each write is saved on more than one node in case the leader fails, and making sure a newly picked leader has every committed write before it accepts reads and writes. This is leader-based Paxos, which MySQL provides as Group Replication, and it prevents invalid signups. Reads also only need the leader, since it's always up to date, unlike a leaderless setup that has to check several replicas. There are two costs: signups only go through while a majority of nodes are up, and writes are slower because each one goes through the leader to the other nodes before it's confirmed, with a pause whenever a new leader is being picked.

## Exactly-Once Deliveries

Imagine a post reaches the database, the server dies, and the post never reaches followers' feeds. A guy might break up with his girlfriend because she didn't like his post! The goal is that if a post reaches the database, it also reaches the feeds. Within one database, a transaction handles that, but this system is spread across several, and nothing makes writes to all of them succeed or fail together. This is the dual-write problem, and I solved it with an outbox: the post and its delivery message are saved to the database in one transaction, and the database forwards the message to Kafka by polling in the background.

Duplicates can still happen: a Cassandra node can lag behind on deletes, the poller can die before Kafka confirms and then retry, or two Kafka consumers can briefly process the same partition. A Redis sorted set would drop duplicates, but it uses much more memory than a list. Instead, each feed keeps a few extra spots so duplicates don't push out real posts, and duplicates are removed when the feed is read.

Known limit: the outbox sends everything waiting in one write. If more than about 20,000 posts pile up, that write takes longer than the timeout, and the outbox stops draining. Sending in smaller chunks would fix this.

## Results

10M users and 1 celebrity, followed by all 10M users. The first 10,000 users also follow 150 regular users each, for 11.5M follows in total. Everything ran on one PC with 24 cores.

The point of a timeline cache is handling heavy traffic. When the hardware can't process and return requests as fast as they come in, they build up in a buffer, and response times keep growing for as long as the traffic continues. So I simulated people posting 1,000 times a second, and at the same time sent feed load requests at a steady rate for 10 seconds, without waiting for earlier ones to finish. I raised the read rate until each version took longer than 10 seconds to answer them all, meaning requests had started building up.

| Strategy | Most feed refreshes/s before load times grew uncontrollably |
|---|---|
| No Caching (build each feed from the database) | 500 |
| Timeline Caching | 9,000 (**18x**) |

At those rates, p99 feed-load time was 30.76 ms without caching and 42.58 ms with timeline caching.

Past 500 feed refreshes/s, building feeds from the database fell further behind with every step, while timeline caching kept up:

| Feed refreshes/s | No Caching p99 | Timeline Caching p99 |
|---|---|---|
| 500 | 30.76 ms | 2.14 ms |
| 750 | 4.55 s | 4.67 ms |
| 1,000 | 11.00 s | 10.79 ms |
| 1,500 | 20.35 s | 4.70 ms |
| 2,000 | 30.83 s | 16.18 ms |
| 5,000 | 85.98 s | 885.71 ms |

The database's times past 500 feed refreshes/s aren't a ceiling. They're how far behind it got in 10 seconds, and longer traffic would make them worse.

Both versions ran through the same API with the same posting traffic, so the difference comes only from where each feed's posts are read. Without caching, each feed refresh is about 450 reads in Cassandra. With timeline caching, it's one read from Redis, light enough that each of the 8 Redis instances stayed about 5% busy at 10,000 feed refreshes/s. The busiest part was the API, which packages and sends each feed.

One batch of 10K posts, including one from the celebrity, reached all feeds in 12 seconds, with Redis about 32% busy on average during delivery (CPU utilization).

Delivering a backlog of posts, with 150 followers per user:

| Setup | Delivery Throughput |
|---|---|
| 1 consumer | 1,903 posts/s |
| 4 consumers | 4,425 posts/s (**2.3x**) |
| 8 consumers | 4,720 posts/s (**2.5x**) |
| 8 consumers + 4 Redis instances | 7,231 posts/s (**3.8x**) |
| 8 consumers + 8 Redis instances | 8,471 posts/s (**4.5x**) |

With one consumer, the consumer is the bottleneck. With 8 consumers, Redis became the bottleneck, because each Redis instance has only one usable core, and it was maxed out. With 8 Redis instances, the consumers are the bottleneck again.

On the earlier setup of 1M users and 10.5M follows:

The secondary index improved p99 follower-fetch latency from 5,754.40 ms to 0.398 ms (~14,000x).

The follower-count column improved p99 popularity-check latency for celebrities from 263.03 ms to 0.095 ms (~2,800x). For regular users, both take about 0.35 ms.

## To Setup and Run

On Linux, install [Go](https://go.dev/dl/), Java 17 (through your package manager, e.g. `sudo apt install openjdk-17-jdk-headless`), [Redis](https://redis.io/downloads/), [MySQL 8.4](https://dev.mysql.com/downloads/mysql/), [Kafka 4.3](https://kafka.apache.org/downloads), and [Cassandra 5.0](https://cassandra.apache.org/_/download.html) with their `bin` folders on your `PATH`. Then run `./start.sh` from the project folder. It starts Redis as 8 instances linked into one cluster. It also gives MySQL's primary node a 4 GB memory buffer, since the default 128 MB can't hold the tables at 10M users.

To stop, run `./stop.sh`. Stopping doesn't delete the stored post and user data.

Both start and stop take around a minute.

I used ghz to send requests to a gRPC API that runs the benchmarks.

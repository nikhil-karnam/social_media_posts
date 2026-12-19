Written in Go with hybrid fan-out caching (Redis), replicated storage (Cassandra and MySQL), cache delivery throughput with Kafka, and a solution to the dual-write problem with no loss nor duplicates. Inspired by Twitter's architecture.

## Caching

Opening feeds can be slow across thousands of users, which requires searching your database for all follows and obtaining their latest post. One way to improve feed fetching is to deliver posts to a local cache or feed mailbox upon posting, and users who want to access their feed can just open the mailbox, which is quick. The posts are also saved to your database for long term storage. There is a problem: if a user has several followers, delivering to all those mailboxes can also be slow because there are so many, and this can slow down feed deliveries for everyone. In my tests, it couldn't even keep up with average load and kept growing the cache delivery times. Thus, celebrities should be handled differently: they are sent to a separate cache. Not a mailbox, but a regular cache where each key is a celebrity and the value holds their latest post. Kafka is used to speed up the cache delivery throughput. Why not send everyone to a regular cache? Because querying 150+ feed keys every time you want to build a timeline with 300K reads a second and ongoing write requests overloads Redis completely. Adding more shards doesn't fix this because putting together a feed still requires cross-shard queries per user, meaning, the load per shard doesn't decrease properly with more shards. More shards also means more opportunities for a request to become slow. So it's not that these other strategies are slower, they literally don't function under load.

## Data Structures

Both a B-tree and LSM tree are special data structures that allow data to persist on disk. However, they both maintain a copy of the latest data in memory. The difference is how the data is stored in disk.
- Writing: The LSM tree is not completely ordered. It is split into chunks called SSTables, and each chunk is ordered. On the other hand, a B-tree is completely ordered. The result is that LSM trees are good at fast writes compared to a B-tree when there is heavy concurrent writing load because under a disk transfer bottleneck, the LSM tree just has to shove the in-memory (memtable) into an SSTable. Done. The B-tree must carefully slot each entry.
- Reading: B-trees are faster when the goal is to read old data in long stretches because everything is ordered.

Posts are stored in Cassandra, which uses LSM trees under the hood. Why choose LSM trees here? Think about our use case for posting: it happens constantly and we want to ensure fast writes for users. Reading from the database does not happen much, except When looking up a specific profile to fetch old posts. The Kafka-style append only log is the worst option because the keys aren't sorted at all.

User data—accounts and follow relationships—are stored in MySQL. This one uses B-trees under the hood. We want reads to be fast because feed deliveies must fetch the list of followers and the number of followers quickly, which is read heavy. I used a secondary index to find followers by the user quickly, at the cost of more storage (creates another B-tree) and write time. I added a separate column for follower count to quickly check if someone is a celebrity to decide cache strategy.

## Replication

To prevent data loss, I replicated both posts and user data. The idea is that if one database dies, the others act as backups.

For posts, the nodes are leaderless. Writes go to all replicas at once and the database can even accept multiple writes at once, making posting very fast, which is important to users. A technique called anti-entropy is used to repair and reconcile the data in the background in Cassandra, which Twitter calls Replica Reconciliation for their custom Manhattan Database. As for user data, there is a constraint: users should not be allowed to sign up with the same email or same username. If this was tried on a leaderless setup, two replicas may accept the writes at the same time, and now you have a consistency problem. Both usernames exist in the database with different emails. Or a recovering node may accept or reject a username when it shouldn't. One simple fix is to make all writes flow one by one through a single source of truth, a leader replica. This leader checks for duplicates. Then use a write quorum to ensure that data is backed up on more than one node, in case the primary fails. Lastly, if the primary dies and a new one is picked, make sure that it has every committed write before it can accept reads and writes. This is nothing but leader-based Paxos or Group Replication with MySQL. You've now prevented invalid signups. Also, only the primary replica needs to be read to ensure updated information since it is guaranteed to be up to date, unlike leaderless, which needs to check all replicas to ensure updated information. This makes reads faster on leader-based. There are two costs: 1) write availability: signups only go through if a majority of nodes are up, and 2) write speed: Paxos must communicate through a leader and then to other nodes to determine if a write should go through. It also stalls during leader election.

## Exactly-Once Deliveries

Imagine this: a post goes to the database, the sender dies, and the post now doesn't make it to the cache, so followers don't see it. A guy might break up with his girlfriend because she didn't end up liking his post! We must fix this problem. The goal is to design the system so that if a post reaches the database, it should also reach the cache. If you wanted to send multiple copies to one location, you can do so with a simple transaction. But when your system is distributed like this one, there is no simple command that ensures atomicity. This is the dual-write problem, which I solved using an outbox. Send the post along with the cache message to the database in one transaction. Then the database forwards the cache message to the cache through asynchronous polling. In the process of doing so, duplicates may occur such as if a Cassandra node is lagging behind in deletes, if the poller dies before receiving an OK from Kafka and retries, if a Kafka zombie consumer starts processing the same partition twice, or if you choose a technique in Cassandra called change data capture instead of polling. One solution is to use a Redis sorted set, which handles duplicates, but that costs a lot of memory compared to a list. The solution I chose is to add extra spots to the list in the cache to give space to duplicates, so unique posts don't get replaced. Essentially, deduplicating on read.

## Results

1M users, 10 celebrities.

Every user follows all 10 celebrities (1M followers each). The first 10,000 users also follow 50 regular users each. 10.5M follow relationships in total.

5 batches sent 10 seconds apart, each with 10,000 normal posts + 10 celeb posts (~1K posts/s).

| Strategy | Feed-Fetch p99 | Slowest Delivery |
|---|---|---|
| No Caching | 173.04 ms | 0 ms |
| Fan Out Everyone's | 9.42 ms | 23,103 ms |
| Fan Out Only Normal Posts (Hybrid) | 8.91 ms | 1,082 ms |

Hybrid matches optimal read performance, and is 19.4x better than no caching.

Hybrid delivers posts 21x faster than fan out everyone's, and it does **4.8%** of fan out everyone's delivery work: 500K normal posts + 10 celeb posts written per batch, instead of 10.5M.

Delivering 10K posts with 150 followers per user:

| Kafka Consumers | Cache-Delivery Throughput |
|---|---|
| 1 | 1,903 posts/s |
| 4 | 4,425 posts/s (**2.3x**) |
| 8 | 5,240 posts/s (**2.75x**) |
| 8 consumers + 4 Redis shards | 7,231 posts/s (**3.8x**) |
| 8 consumers + 8 Redis shards | 8,471 posts/s (**4.5x**) |

With one consumer, the consumer is the bottleneck. With 8 consumers, Redis CPU became the bottleneck because each Redis instance has only one usable core which was being maxed out. At 8 shards, the consumers are now the bottleneck again.

Secondary index improved p99 follower-fetch latency from 5,754.40 ms to 0.398 ms (~14,000x).

Column for follower count improved p99 popularity-check latency for celebrities from 263.03 ms to 0.095 ms (~2,800x). For regular users, both take about 0.35 ms.

## To Setup and Run

On Linux, install [Go](https://go.dev/dl/), Java 17 (through your package manager, e.g. `sudo apt install openjdk-17-jdk-headless`), [Redis](https://redis.io/downloads/), [MySQL 8.4](https://dev.mysql.com/downloads/mysql/), [Kafka 4.3](https://kafka.apache.org/downloads), and [Cassandra 5.0](https://cassandra.apache.org/_/download.html) with their `bin` folders on your `PATH`. Then run `./start.sh` from the project folder.

To stop:
Run `./stop.sh`. Stopping does not delete the stored post and user data.

Both start and stop should take around a minute to finish.

I used ghz and sent commands to a gRPC API that calls functions to run performance benchmarks.

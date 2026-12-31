This is a brief introduction of Mongo-Shake, please visit [english wiki](https://github.com/aliyun/mongo-shake/wiki/MongoShake-Detailed-Documentation) or [chinese wiki](https://yq.aliyun.com/articles/603329) if you want to see more details including architecture, data flow, performance test, business showcase and so on.

*  [English document](https://github.com/aliyun/mongo-shake/wiki/MongoShake-Detailed-Documentation)
*  [中文架构介绍文档](https://yq.aliyun.com/articles/603329)
*  [第一次使用，如何配置](https://github.com/alibaba/MongoShake/wiki/%E7%AC%AC%E4%B8%80%E6%AC%A1%E4%BD%BF%E7%94%A8%EF%BC%8C%E5%A6%82%E4%BD%95%E8%BF%9B%E8%A1%8C%E9%85%8D%E7%BD%AE%EF%BC%9F)
*  [Tutorial](https://github.com/alibaba/MongoShake/wiki/tutorial-about-how-to-set-up)
*  [FAQ document](https://github.com/aliyun/mongo-shake/wiki/FAQ)
*  [MongoShake最佳实践](https://yq.aliyun.com/articles/719704)
*  [Performance test document](https://github.com/aliyun/mongo-shake/wiki/MongoShake-Performance-Document)

# Mongo-Shake
---
Mongo-Shake is developed and maintained by Nosql Team in Alibaba-Cloud.<br>
Mongo-Shake is a universal platform for services based on MongoDB's oplog. It fetches oplog from source mongo database, and replays in the target mongo database or sends to other ends in different tunnels. If the target side is mongo database which means replay oplog directly, it's like a syncing tool that used to copy data from source MongoDB to another MongoDB to build redundant replication or active-active replication. Except for this direct way, there are others tunnel types such like rpc, file, tcp, kafka. Receivers wrote by users must define their own interfaces to connecting to these tunnels respectively. Users can also define their own tunnel type which is pluggable. If connecting to a third-party message middleware like kafka, the consumer can get the subscriber data in an asynchronous way in pub/sub module flexibly.
Here comes general data flow, <br>
![pic1](resources/dataflow.png)<br>
The source can be either single mongod, replica set or sharding while target can be mongod or mongos. If the source is replica set, we suggest fetching data from secondary/hidden to ease the primary pressure. If the source is sharding, every shard should connect to Mongo-Shake. There can be several mongos on the target side to keep high availability, and different data will be hashed and written to different mongos.

# Parallel Replication
---
There are three options for parallel replication which we call 'shad\_key': __id__, __collection__ and __auto__. __id__ means the concurrency granularity is document while __collection__ means the granularity is collection/table. __auto__ option is decided by if there has unique index of any collection, it will change to __collection__ with unique index exist otherwise __id__.

# High Availability
---
Mongo-Shake periodically persistent its context into register center which by default is the source database. Currently, the context is checkpoint which marks the position of successfully replay oplog.<br>
Hypervisor mechanism is also supported so that it will restart immediately when dies(`master_quorum` in configuration).
`master_quorum` only supports `checkpoint.storage=database`; when `master_quorum=true`, `master_quorum.election_id` must be set to a valid MongoDB ObjectID and kept unique per independent sync job or HA group.

# Filter
---
Support filtering database and collection namespace with whitelist and blacklist.

# DDL Syncing
---
Starting with version 1.5, MongoShake supports syncing DDL by using global barrier. Once fetching DDL oplog, MongoShake adds a barrier so that all the subsequent oplogs wait in the queue until this oplog is written into the target MongoDB or tunnel and the checkpoint is updated. Currently, DDL is only supported for ReplicaSet on the source side(target side can be ReplicaSet or Sharding), we will support Sharding in the later version.<br>
![ddl](resources/ddl_support.png)

# Global ID
---
In Aliyun internal version, global id(also called gid) is supported which marks the id of the database. It can be used to avoid loop when two databases become backup of each other. Mongo-Shake only fetches the oplogs equal to source database id, all the oplogs are fetched when no gid is given. For current opensource version, it's not supported limited by the modification of MongoDB kernel.<br>
If you want to build active-active replication without `gid` supported, please visit [FAQ document](https://github.com/alibaba/MongoShake/wiki/FAQ) to see more details.<br>

# Tunnel
---
As mentioned above, we support several tunnel types such like: rpc, tcp, file, kafka, mock and direct. __rpc__ and __tcp__ means connecting to receiver synchronously by net/rpc and TCP respectively; __file__ means writing output into file; __kafka__ is an asynchronous way of sending the message; __mock__ is used by testing that throws away all the data; __direct__ means writing into target MongoDB directly. Users can also add or modify current tunnel type.<br>
We offer receiver to connect to different tunnels like: rpc, tcp, file, mock and kafka. Please visit [FAQ document](https://github.com/aliyun/mongo-shake/wiki/FAQ) to see more details.

# Compressor
---
Gzip, zlib, deflate compressor are supported in batched oplogs before sending.

# Monitor & Debug
---
Users could monitor or debug Mongo-Shake through RESTful API, please visit [FAQ document](https://github.com/aliyun/mongo-shake/wiki/FAQ) to see more details.

Users could also monitor replication metrics with Prometheus exporter. See more details in [mongoshake-prometheus-exporter](https://github.com/osgurisdosre/mongoshake-prometheus-exporter) and [issue#859](https://github.com/alibaba/MongoShake/issues/859)

Since v2.8.8, MongoShake also support prometheus metrics. See more details in [README](/docs/monitor). The following is an example:
![monitor_prometheus_example2](resources/monitor_prometheus_example1.png )
![monitor_prometheus_example2](resources/monitor_prometheus_example2.png )

# Other Details
---
Mongo-Shake uses [go-driver](github.com/mongodb/mongo-go-driver)  to fetch oplogs from source MongoDB which is later than the given timestamp in configuration. Then, it filters oplogs based on whitelist, blacklist, and gid. All the oplogs will be transferred at least once which is acceptable because of idempotent of oplog DML. We use __seq__ and __ack__ to make sure the package is received which is similar to the sequence and acknowledgment numbers in TCP.<br>
The oplogs are batched together in the handling pipeline.<br>
Users can adjust the worker concurrency and executor concurrency according to the different environment.<br>
Please see the detail documents listed at the beginning if you want to see more details.<br>

# Code branch rules
version rules: a.b.c.

*  a: major version
*  b: minor version. **even number means stable version**. e.g. 1.2.x, 1.4.x, 2.0.x are stable while 1.5.x, 2.1.x aren't.
*  c: bugfix version

| branch name | rules |
| - | :- |
| master | master branch, pushing code is not allowed. store the latest stable version. |
| **develop**(main branch) | develop branch. all the branches below fork from this. |
| feature-\* | new feature branch. forked from develop branch and then merge back after finish developing, testing, and code review. |
| bugfix-\* | bugfix branch. forked from develop branch and then merge back after finish developing, testing, and code review. |
| improve-\* | improvement branch. forked from develop branch and then merge back after finish developing, testing, and code review.  |

tag rules:
add tag when releasing: "release-v{version}-{date}". for example: "release-v1.0.2-20180628"

# Usage
---
Run `./bin/collector.darwin` or `collector.linux` which is built in OSX and Linux respectively.

## Compatibility

The mainline uses the MongoDB Go driver v2 line, which requires **MongoDB 4.4 or
newer** on both the source and the target. The driver enforces this: connecting to
an older server fails every operation with
`server ... reports wire version N, but this version of the Go driver requires at least 9 (MongoDB 4.4)`.

If you run MongoDB 3.6, 4.0 or 4.2, use the **`support/driver-v1`** branch, which
stays on the v1 driver. That branch accepts data-correctness and security fixes
only, not new features. Those server versions are themselves past MongoDB's
official end-of-life, so please plan a server upgrade. See [BRANCHES.md](BRANCHES.md)
for the support policy and the backport workflow.

Two further notes:

* DDL replay of `dropIndexes` relies on `applyOps`, which returns success but
  silently does nothing on MongoDB 4.4 / 5.0 / 6.0. It takes effect from 7.0 on.
* The test suite is not version-gated: tests that need timeseries (5.0+),
  `changeStreamPreAndPostImages` (6.0+) or `prepareUnique` (7.0+) fail rather than
  skip on older servers. A fully green suite currently requires MongoDB 7.0+.

## Driver v2 URI option changes

The v2 driver changed two legacy write-related URI options:

* `socketTimeoutMS` is parsed but no longer applied by v2. MongoShake translates
  it to the client-level `timeoutMS` operation timeout when `timeoutMS` is not
  set explicitly (`0` leaves no deadline). This bounds the whole operation
  rather than each socket read/write.
* `wTimeoutMS` is ignored by v2 and is no longer sent to the server as
  `writeConcern.wtimeout`. MongoShake logs a startup warning when a configured
  MongoDB URI sets it. Remove it, or set `timeoutMS` if a client-side operation
  bound is acceptable — note that `timeoutMS` aborts the whole operation and is
  not an equivalent replacement for limiting only the server-side majority wait.

Or you can build mongo-shake yourself according to the following steps (Go 1.27.3 or newer is required; older toolchains download it through GOTOOLCHAIN when network access is available, and offline builders must install it first):

*  git clone https://github.com/alibaba/MongoShake.git
*  cd MongoShake
*  make
*  ./bin/collector -conf=conf/collector.conf 

please note: user must modify collector.conf first to match needs. You can also use \"start.sh\" script which supports hypervisor mechanism in Linux OS only.

# TLS
---
Set `mongo_ssl_root_ca_file` to enable TLS for the source and target MongoDB
connections (setting it enables TLS even if the URI has no `tls=true`). The CA
bundle is used to verify the server certificate chain, and every certificate in
the PEM file is loaded. Hostname verification is disabled so IP-addressed
endpoints keep working; use a CA that only signs the endpoints MongoShake
connects to.

`tunnel.mongo_ssl_root_ca_file` applies the same behaviour to the direct tunnel
and Kafka TLS connection, and `checkpoint.storage.url.mongo_ssl_root_ca_file`
applies it to the checkpoint store. If `checkpoint.storage.url` points at a
source host set (including the default fallback when it is unset; credentials
and query options such as `appName` do not affect the match), the source CA
option is used when the checkpoint CA option is empty. When a CA option is set,
client certificates loaded from the URI (for example `tlsCertificateKeyFile`)
are preserved; the configured CA remains authoritative for server verification.

If a connection fails with `server certificate chain verification failed`,
check that the bundle chains to the server certificate, that the certificate is
not expired, and that it carries the ServerAuth extended key usage.

## Client certificates

Client certificates can also be configured directly, paired with the CA options
above:

- `mongo_ssl_client_cert_file` / `mongo_ssl_client_key_file` for source
  connections
- `tunnel.mongo_ssl_client_cert_file` / `tunnel.mongo_ssl_client_key_file`
  for the MongoDB direct tunnel target (not Kafka)
- `checkpoint.storage.url.mongo_ssl_client_cert_file` /
  `checkpoint.storage.url.mongo_ssl_client_key_file` for MongoDB checkpoint
  access, probing and quorum

The certificate and key must be set together and must be unencrypted PEM files;
a combined PEM can be referenced by both options. Configuring a client
certificate fails fast when the corresponding connection URI already declares
one (`tlsCertificateKeyFile` or the separate cert/key options), including an
empty or unreadable declaration. Existing behavior is unchanged when these
options are unset. Configured certificates enable TLS for that role even when
the URI omits `tls=true`; remove any misleading `tls=false` from the URI. They
do not change authentication: mTLS with SCRAM still authenticates with SCRAM,
and X.509 users keep `authMechanism=MONGODB-X509&authSource=$external` in the
URI.

Checkpoint identity follows the same endpoint matching as the CA fallback: an
explicit checkpoint certificate pair wins; a checkpoint URI with its own client
certificate uses the URI identity instead of inheriting; an explicit checkpoint
CA blocks automatic inheritance. When the checkpoint points at a source endpoint
and neither an explicit checkpoint identity nor CA is set, the source
certificate is inherited only when the source and checkpoint use the same TCP
dial topology and compatible server verification (URI CA files must match
unless a configured CA is already in effect).

# Shake series tool
---
We also provide some tools for synchronization in Shake series.<br>

* [MongoShake](https://github.com/aliyun/MongoShake): mongodb data synchronization tool.
* [RedisShake](https://github.com/aliyun/RedisShake): redis data synchronization tool.
* [RedisFullCheck](https://github.com/aliyun/RedisFullCheck): redis data synchronization verification tool.

# Thanks
---
| Username |         Mail          |
| :------: |:---------------------:|
| lydarkforest | linyunads1379@163.com |
| diggzhang |  diggzhang@gmail.com  |
| ManleyLiu |    daywbdb@qq.com     |
| hustchensi |   chensi_04@126.com   |
| HelloCodeMing | huanmingwong@163.com  |
| cocoakekeyu | cocoakekeyu@gmail.com |
| lixj1103 |   244769542@qq.com    |
| xzshinan | shinan@gongchang.com  |
| tzjavadmg |   codyzeng@163.com    |
| dx8439 |   171390022@qq.com    |
| monkeyWie |                       |
| raydy.yan |  yajuyan@hotmail.com  |
| loda507 |   741536172@qq.com    |
| 骑着蜗牛的兔子 |   348978774@qq.com    |
| lijwww |   2530877879@qq.com   |
| nanmu42 |      i@nanmu.me       |
| zemul | zemiaozhou@gmail.com  |
| renheqiang |                       |
| dobesv |   dobesv@gmail.com    |
| pengzhenyi2015 | 503282373@qq.com |
| SisyphusSQ | https://sisyphuslab.cn |
| mrnonz | http://mrnonz.com |
| ccfuncy | |
| conan912 | |
| FranzLi347 | lifranz347@gmail.com |
| Suarez1024 | |
| hyeonghwa | park-hyeonghwa@linecorp.com |
| aitz-art | atz.natthawut@gmail.com |
| liusf1993 | liusf12@live.com |
| Avicennasis | Avicennasis@gmail.com |

# Containerized E-Learning Data Ingestion & Storage Pipeline (PoC)

A 6-container Docker proof-of-concept data pipeline demonstrating real-time event streaming and batch ingestion for an e-learning platform using **Apache Kafka, Hadoop HDFS, Apache Sqoop, HBase, MySQL 8.0, and Python**.

## Architecture
```text
[Python Producer]
       |  (JSON events partitioned by student_id, 3 partitions)
       v
 [Apache Kafka]  <--->  [Zookeeper]  <--->  [HBase (Thrift :9090)]
       |                                           ^
       v                                           | (Zero-padded RowKey:
[Python Consumer]                                  |  student_id#timestamp#seq)
   |        |                                      |
   |        +--------------------------------------+
   |        |
   v        v
[HDFS]   [MySQL 8.0 (learning_events)]
 /raw/kafka/   |
               | (Apache Sqoop 1.4.7: Full & Incremental Append)
               v
         [HDFS /raw/sqoop/]
```

## My Role & Contributions
- **Team Size:** 3 (Big Data Systems Course Project, Saigon University)
- **My Responsibilities:**
  - **Containerized Infrastructure (`docker-compose.yml`, `sqoop/Dockerfile.sqoop`):** Deployed and debugged the 6-container stack (`zookeeper`, `kafka`, `namenode+sqoop`, `datanode`, `mysql-elearning`, `hbase`) on macOS Apple Silicon (`platform: linux/amd64`).
  - **Dependency & Networking Fixes:** Resolved Debian Stretch EOL package repositories and Sqoop 1.4.7--Hadoop 3.2.1 JAR conflicts; handled WebHDFS `HTTP 307` redirect hostname rewriting (`datanode:9864` $\rightarrow$ `localhost:9864`) in `kafka/consumer.py`.
  - **Streaming & Storage Integration:** Configured Kafka topic partitioning by `student_id`, indexed MySQL schema (`mysql/init.sql`), zero-padded HBase composite RowKeys for `PrefixFilter` queries, and Sqoop Full/Incremental Append shell automation (`sqoop/run_sqoop.sh`).

## Prerequisites (External Binaries Excluded from Git)
Before building the `namenode` image, download the following 4 archives/JARs into `sqoop/`:
1. `sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz` (Apache Sqoop 1.4.7 archive)
2. `mysql-connector-java-8.0.30.jar`
3. `commons-lang-2.6.jar`
4. `commons-io-2.4.jar`

## Quick Start
1. Start the 6-container cluster:
   ```bash
   docker compose up -d --build
   ```
2. Initialize HDFS Data Lake directories and HBase table:
   ```bash
   docker exec namenode bash -c "bash /path/to/hdfs_setup.sh"
   pip install -r nhom3/requirements.txt
   python3 nhom3/hbase_init.py
   ```
3. Run the streaming Producer and Consumer (in two terminals):
   ```bash
   pip install -r kafka/requirements.txt
   python3 kafka/producer.py
   python3 kafka/consumer.py
   ```
4. Run Sqoop Full or Incremental Append import from MySQL to HDFS:
   ```bash
   docker exec namenode bash /opt/sqoop/run_sqoop.sh full
   docker exec namenode bash /opt/sqoop/run_sqoop.sh incremental <last_event_id>
   ```

## Repository Structure
```text
.
├── docker-compose.yml     # 6-container orchestration (Kafka, Zookeeper, HDFS, Sqoop, MySQL, HBase)
├── hadoop.env             # Hadoop cluster configuration
├── kafka/
│   ├── producer.py        # Synthetic e-learning event stream generator (partitioned by student_id)
│   ├── consumer.py        # Multi-sink batch writer (WebHDFS, MySQL executemany, HBase Thrift)
│   └── requirements.txt
├── mysql/
│   └── init.sql           # Indexed learning_events table schema
├── nhom3/
│   ├── hdfs_setup.sh      # HDFS Data Lake directory setup (/raw/kafka, /raw/sqoop, /processed)
│   ├── hbase_init.py      # HBase table initialization via HappyBase
│   └── requirements.txt
├── sqoop/
│   ├── Dockerfile.sqoop   # Custom Hadoop 3.2.1 NameNode + Sqoop 1.4.7 image
│   └── run_sqoop.sh       # Full & Incremental Append Sqoop import wrapper
└── DLL FINAL.pdf          # Project documentation & execution screenshots
```

## Known PoC Limitations & Production Next Steps
Because this project was built as an academic PoC on synthetic events (1 event/sec, hundreds of test records), moving to production would require:
- **Preventing HDFS Small Files & Overwrites:** Replace 10-event WebHDFS writes with larger micro-batches (or Kafka Connect HDFS Sink) and UUID/partition-offset filenames instead of second-level timestamps.
- **Exactly-Once / At-Least-Once Guarantees:** Disable Kafka `enable_auto_commit` and commit offsets manually only after all downstream sinks succeed, with retry/dead-letter handling.
- **Secrets & Orchestration:** Externalize credentials to `.env`/Vault and schedule incremental ingestion + Spark/Hive transformations via Apache Airflow.

from kafka import KafkaConsumer
import requests
import json
import mysql.connector
import happybase
from datetime import datetime

KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_NAME              = 'elearning-events'

# Nhóm 1 – HDFS
HDFS_NAMENODE   = 'http://localhost:9870'
HDFS_OUTPUT_DIR = '/raw/kafka/elearning-events'

# Nhóm 2 – MySQL
MYSQL_CONFIG = {
    "host":     "127.0.0.1",
    "port":     3307,
    "user":     "elearning_user",
    "password": "elearning_pass",
    "database": "elearning_db",
}

# Nhóm 3 – HBase
HBASE_HOST  = 'localhost'
HBASE_PORT  = 9090
HBASE_TABLE = 'elearning_events'

BATCH_SIZE  = 10
event_counter = 0   # dùng để tạo row key unique


# ── Nhóm 1: Ghi HDFS ─────────────────────────────────────────
def write_to_hdfs(batch: list) -> None:
    ts      = datetime.now().strftime('%Y%m%d_%H%M%S')
    path    = f"{HDFS_OUTPUT_DIR}/events_{ts}.json"
    content = '\n'.join(json.dumps(e, ensure_ascii=False) for e in batch)

    url = f"{HDFS_NAMENODE}/webhdfs/v1{path}?op=CREATE&user.name=root&overwrite=true"
    r1  = requests.put(url, allow_redirects=False, data=content.encode('utf-8'))

    if r1.status_code == 307:
        redirect = r1.headers['Location'].replace(
            r1.headers['Location'].split('/')[2], 'localhost:9864'
        )
        r2 = requests.put(redirect, data=content.encode('utf-8'))
        if r2.status_code in (200, 201):
            print(f"[HDFS]  Ghi {len(batch):>2} events → {path}")
        else:
            print(f"[HDFS ERROR] {r2.status_code}: {r2.text}")
    else:
        print(f"[HDFS ERROR] {r1.status_code}")


# ── Nhóm 2: Ghi MySQL ────────────────────────────────────────
def write_to_mysql(conn, batch: list) -> None:
    cursor = conn.cursor()
    sql = """
        INSERT INTO learning_events (
            timestamp, student_id, course_id, course_name,
            lesson_id, action, device,
            study_duration_seconds, lesson_progress_percentage, activity_status
        ) VALUES (
            %(timestamp)s, %(student_id)s, %(course_id)s, %(course_name)s,
            %(lesson_id)s, %(action)s, %(device)s,
            %(study_duration_seconds)s, %(lesson_progress_percentage)s, %(activity_status)s
        )
    """
    cursor.executemany(sql, batch)
    conn.commit()
    cursor.close()
    print(f"[MySQL] Insert {len(batch):>2} events → learning_events")


# ── Nhóm 3: Ghi HBase ────────────────────────────────────────
def make_row_key(student_id, timestamp: str, event_id: int) -> bytes:
    """
    Row key: student_id_padded#timestamp#event_id_padded
    Ví dụ  : 01074#20260418143005#00001
    """
    try:
        ts = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S").strftime("%Y%m%d%H%M%S")
    except Exception:
        ts = timestamp.replace(" ", "").replace("-", "").replace(":", "")
    return f"{str(student_id).zfill(5)}#{ts}#{str(event_id).zfill(5)}".encode()


def write_to_hbase(hbase_table, batch: list, start_id: int) -> None:
    b = hbase_table.batch()
    for i, e in enumerate(batch):
        row_key = make_row_key(e['student_id'], e['timestamp'], start_id + i)
        b.put(row_key, {
            b'info:timestamp':                  str(e['timestamp']).encode(),
            b'info:student_id':                 str(e['student_id']).encode(),
            b'info:course_id':                  str(e['course_id']).encode(),
            b'info:course_name':                str(e['course_name']).encode(),
            b'info:lesson_id':                  str(e['lesson_id']).encode(),
            b'info:action':                     str(e['action']).encode(),
            b'info:device':                     str(e['device']).encode(),
            b'info:study_duration_seconds':     str(e['study_duration_seconds']).encode(),
            b'info:lesson_progress_percentage': str(e['lesson_progress_percentage']).encode(),
            b'info:activity_status':            str(e['activity_status']).encode(),
        })
    b.send()
    print(f"[HBase] Ghi {len(batch):>2} events → {HBASE_TABLE}")


# ── Main ─────────────────────────────────────────────────────
def main():
    global event_counter

    consumer    = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='elearning-consumer-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    )
    mysql_conn  = mysql.connector.connect(**MYSQL_CONFIG)
    hbase_conn  = happybase.Connection(host=HBASE_HOST, port=HBASE_PORT)
    hbase_table = hbase_conn.table(HBASE_TABLE)

    print("=" * 60)
    print(" CONSUMER – Kafka → HDFS + MySQL + HBase")
    print(f" Topic : {TOPIC_NAME} | Batch: {BATCH_SIZE} | Ctrl+C để dừng")
    print("=" * 60)

    batch = []
    try:
        for message in consumer:
            event = message.value
            batch.append(event)
            print(
                f"[RECV]  offset={message.offset:>5}"
                f" | {event.get('action'):<25}"
                f" | student={event.get('student_id')}"
                f" | course={event.get('course_id')}"
            )

            if len(batch) >= BATCH_SIZE:
                write_to_hdfs(batch)                             # Nhóm 1
                write_to_mysql(mysql_conn, batch)                # Nhóm 2
                write_to_hbase(hbase_table, batch, event_counter)  # Nhóm 3
                event_counter += len(batch)
                batch = []

    except KeyboardInterrupt:
        print("\n[STOP] Consumer dừng.")
        if batch:
            write_to_hdfs(batch)
            write_to_mysql(mysql_conn, batch)
            write_to_hbase(hbase_table, batch, event_counter)
            print(f"[FLUSH] Xử lý {len(batch)} events còn lại.")
    finally:
        mysql_conn.close()
        hbase_conn.close()


if __name__ == '__main__':
    main()
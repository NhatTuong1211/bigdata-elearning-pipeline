MYSQL_HOST="mysql-elearning"
export HADOOP_CLASSPATH="/opt/sqoop/lib/commons-lang-2.6.jar:/opt/sqoop/lib/commons-io-2.4.jar:/opt/sqoop/lib/mysql-connector-java.jar:/tmp/sqoop-bindir"
MYSQL_PORT="3306"
MYSQL_DB="elearning_db"
MYSQL_USER="elearning_user"
MYSQL_PASS="elearning_pass"
JDBC_URL="jdbc:mysql://${MYSQL_HOST}:${MYSQL_PORT}/${MYSQL_DB}?useSSL=false&allowPublicKeyRetrieval=true"
HDFS_TARGET="/raw/sqoop/learning_events"

MODE=${1:-"full"}
LAST_VALUE=${2:-0}

echo "═══════════════════════════════════════"
echo " SQOOP IMPORT – learning_events → HDFS"
echo " Chế độ: ${MODE}"
echo "═══════════════════════════════════════"

if [ "${MODE}" = "full" ]; then
    hdfs dfs -mkdir -p ${HDFS_TARGET}
    sqoop import \
      --connect "${JDBC_URL}" \
      --username "${MYSQL_USER}" \
      --password "${MYSQL_PASS}" \
      --table learning_events \
      --target-dir "${HDFS_TARGET}" \
      --outdir /tmp/sqoop-outdir \
      --bindir /tmp/sqoop-bindir \
      --fields-terminated-by ',' \
      --lines-terminated-by '\n' \
      --num-mappers 1 \
      --delete-target-dir
    echo "✓ Full import hoàn thành"
    echo ""
    echo "Kiểm tra MAX(event_id) để dùng cho incremental:"
    echo "  docker exec mysql-elearning mysql -u elearning_user -pelearning_pass elearning_db \\"
    echo "    -e \"SELECT MAX(event_id) FROM learning_events;\""

elif [ "${MODE}" = "incremental" ]; then
    if [ "${LAST_VALUE}" -eq 0 ]; then
        echo "[ERROR] Truyền last-value. Ví dụ: bash run_sqoop.sh incremental 50"
        exit 1
    fi
    echo "last-value = ${LAST_VALUE}"
    sqoop import \
      --connect "${JDBC_URL}" \
      --username "${MYSQL_USER}" \
      --password "${MYSQL_PASS}" \
      --table learning_events \
      --target-dir "${HDFS_TARGET}" \
      --outdir /tmp/sqoop-outdir \
      --bindir /tmp/sqoop-bindir \
      --fields-terminated-by ',' \
      --num-mappers 1 \
      --incremental append \
      --check-column event_id \
      --last-value ${LAST_VALUE}
    echo "✓ Incremental import hoàn thành"
else
    echo "[ERROR] Dùng: full | incremental"
    exit 1
fi
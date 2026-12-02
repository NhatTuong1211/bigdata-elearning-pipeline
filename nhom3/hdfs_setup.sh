#!/bin/bash
# hdfs_setup.sh – Nhóm 3: Thiết kế cấu trúc lưu trữ HDFS
#
# Chạy: docker exec -it namenode bash /nhom3/hdfs_setup.sh

echo "════════════════════════════════════════════════"
echo " NHÓM 3 – Thiết kế cấu trúc lưu trữ HDFS"
echo "════════════════════════════════════════════════"
echo ""

# ── Bước 1: Tạo cấu trúc thư mục ────────────────────────────
echo "[Bước 1] Tạo cấu trúc thư mục..."
echo ""

# Raw zone – dữ liệu thô, Nhóm 1+2 ghi vào
hdfs dfs -mkdir -p /raw/kafka/elearning-events
echo "  ✓ /raw/kafka/elearning-events   ← Nhóm 1 (JSON)"

hdfs dfs -mkdir -p /raw/sqoop/learning_events
echo "  ✓ /raw/sqoop/learning_events    ← Nhóm 2 (CSV)"

# Processed zone – để trống, Nhóm 4 ghi vào sau
hdfs dfs -mkdir -p /processed/learning_events
echo "  ✓ /processed/learning_events    ← Nhóm 4 ghi sau"

echo ""

# ── Bước 2: Kiểm tra dữ liệu từ Nhóm 1+2 ────────────────────
echo "[Bước 2] Kiểm tra dữ liệu từ Nhóm 1 và Nhóm 2..."
echo ""

echo "  [Nhóm 1] /raw/kafka/elearning-events/"
COUNT=$(hdfs dfs -ls /raw/kafka/elearning-events 2>/dev/null | grep -c "^-")
if [ "$COUNT" -gt 0 ]; then
    echo "    ✓ Số file JSON: $COUNT"
    hdfs dfs -ls /raw/kafka/elearning-events | tail -3
else
    echo "    ✗ Chưa có dữ liệu – chạy Nhóm 1 trước"
fi
echo ""

echo "  [Nhóm 2] /raw/sqoop/learning_events/"
COUNT=$(hdfs dfs -ls /raw/sqoop/learning_events 2>/dev/null | grep -c "^-")
if [ "$COUNT" -gt 0 ]; then
    echo "    ✓ Số file CSV: $COUNT"
    hdfs dfs -ls /raw/sqoop/learning_events
else
    echo "    ✗ Chưa có dữ liệu – chạy Nhóm 2 (Sqoop) trước"
fi
echo ""

# ── Bước 3: In cấu trúc tổng quan ────────────────────────────
echo "[Bước 3] Cấu trúc HDFS hiện tại:"
echo ""
hdfs dfs -ls -R / 2>/dev/null | grep -E "^d" | awk '{print "  "$0}'
echo ""

echo "════════════════════════════════════════════════"
echo " Thiết kế cấu trúc HDFS hoàn thành!"
echo ""
echo " Cấu trúc:"
echo "   /raw/kafka/elearning-events/  ← JSON (Nhóm 1)"
echo "   /raw/sqoop/learning_events/   ← CSV  (Nhóm 2)"
echo "   /processed/learning_events/   ← trống, chờ Nhóm 4"
echo ""
echo " Tiếp theo: python hbase_init.py"
echo "════════════════════════════════════════════════"
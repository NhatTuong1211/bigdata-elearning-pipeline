import happybase

HBASE_HOST = 'localhost'
HBASE_PORT = 9090
TABLE_NAME = 'elearning_events'

# ── Thiết kế bảng ─────────────────────────────────────────────
#
# ROW KEY: student_id_padded#timestamp#event_id_padded
# Ví dụ  : 01074#20260418143005#00001
#
# Lý do:
#   - Zero-pad student_id 5 chữ số → sort đúng thứ tự số
#   - Scan prefix "01074#" → toàn bộ lịch sử 1 sinh viên theo thời gian
#   - event_id cuối đảm bảo unique khi trùng timestamp
#
# COLUMN FAMILY (1): info
#   info:timestamp
#   info:student_id
#   info:course_id
#   info:course_name
#   info:lesson_id
#   info:action
#   info:device
#   info:study_duration_seconds
#   info:lesson_progress_percentage
#   info:activity_status

COLUMN_FAMILIES = {
    'info': dict(max_versions=1),
}


def main():
    print("=" * 60)
    print(" NHÓM 3 – Khởi tạo bảng HBase")
    print(f" Host: {HBASE_HOST}:{HBASE_PORT} | Bảng: {TABLE_NAME}")
    print("=" * 60)
    print()

    try:
        conn = happybase.Connection(host=HBASE_HOST, port=HBASE_PORT)
        print("[OK] Kết nối HBase thành công")
        print()

        existing = [t.decode() for t in conn.tables()]
        if TABLE_NAME in existing:
            print(f"[INFO] Bảng '{TABLE_NAME}' đã tồn tại.")
            ans = input("Xóa và tạo lại? (y/n): ").strip().lower()
            if ans == 'y':
                conn.delete_table(TABLE_NAME, disable=True)
                print("[OK] Đã xóa bảng cũ")
            else:
                print("[INFO] Giữ nguyên. Thoát.")
                conn.close()
                return

        conn.create_table(TABLE_NAME, COLUMN_FAMILIES)
        print(f"[OK] Tạo bảng '{TABLE_NAME}' thành công")
        print()

        print("─── Thiết kế bảng ───────────────────────────────────")
        print(f"  Tên bảng : {TABLE_NAME}")
        print(f"  Row key  : student_id_padded#timestamp#event_id_padded")
        print(f"  Ví dụ    : 01074#20260418143005#00001")
        print()
        print("  Column family: info (1 family)")
        print("    info:timestamp")
        print("    info:student_id")
        print("    info:course_id")
        print("    info:course_name")
        print("    info:lesson_id")
        print("    info:action")
        print("    info:device")
        print("    info:study_duration_seconds")
        print("    info:lesson_progress_percentage")
        print("    info:activity_status")
        print()

        conn.close()
        print("=" * 60)
        print(" HBase init hoàn thành!")
        print(" Dữ liệu sẽ được ghi vào khi chạy consumer.py")
        print(" (Kafka → Consumer → HBase)")
        print("=" * 60)

    except Exception as e:
        print(f"[ERROR] {e}")
        print("Kiểm tra: docker-compose ps | HBase running?")
        print("Đợi 60 giây sau docker-compose up -d rồi thử lại")


if __name__ == '__main__':
    main()
# Phạm vi mô phỏng và tài liệu tham khảo

## Engine của bài

SourceDatabase dùng SQLite trong RAM; WAL, slot, broker và registry là mô hình giảng dạy. LSN guard giữ dấu xóa để sự kiện cũ không làm sống lại dòng; chương trình không chạy connector Debezium thật.
M3 có bốn lượt đối chứng để so riêng ảnh hưởng của replay và kiểu sink.

## Tham khảo ngoài core

Các file trong [docker/](docker) và dbt là cấu hình tham khảo tùy chọn, không phải stack đã nghiệm thu trên máy học viên. Chúng không được dùng làm bằng chứng đã vận hành Kafka/Postgres thật.

Nguồn: [PostgreSQL logical decoding](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html), [Debezium outbox](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html).

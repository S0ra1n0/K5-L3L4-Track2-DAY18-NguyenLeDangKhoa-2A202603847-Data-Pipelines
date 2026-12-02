# Lab 18 — Data Pipelines: CDC, Outbox và Crash/Replay

**Bài cá nhân · K5 · L3/L4 · Track2 · Day18.**
Buổi thực hành theo đề: 02/12/2026, 15:45–17:35 GMT+7 (110 phút); kiểm tra tại lớp 17:35–18:00. Hạn nộp: **23:59 GMT+7 ngày 02/12/2026**, trừ thông báo riêng của coach/LMS.

## Bạn sẽ làm ra gì?

Bạn hoàn thiện `lab/src/template.py` trên dữ liệu tổng hợp LogiX-VN, giữ kết quả tự kiểm và tự viết báo cáo `report/individual/MSSV_HoTen.md`. Trọng tâm là chứng minh dữ liệu vẫn đúng sau consumer crash và replay.
Mỗi checkpoint có sản phẩm và dấu hiệu hoàn thành trong [docs/CHECKPOINTS.md](docs/CHECKPOINTS.md). Điểm và bằng chứng nằm ở [docs/RUBRIC.md](docs/RUBRIC.md).

## Phạm vi độc lập của bài

Bộ dữ liệu vận đơn, sự kiện CDC, schema, engine và kiểm thử của Lab 18 đều nằm trong repo này. Core chỉ dùng thư viện chuẩn Python và pytest; chỉ cần một bản clone của repo để làm M1–M5.

## Chuẩn bị và bắt đầu

Repo đề bài: [K5-L3L4-Track2-Day18-Data-Pipelines](https://github.com/VinUni-AI20k/K5-L3L4-Track2-Day18-Data-Pipelines). Tải hoặc clone repo này trước khi thực hiện các bước bên dưới.

Dùng Python 3.10 trở lên; core chạy trên laptop, không cần API key, tài khoản cloud hoặc Docker. Cài dependency cần Internet một lần; sau đó core chạy cục bộ. Mở terminal tại thư mục chứa README này:

```bash
python -m venv .venv
```

Kích hoạt môi trường trước khi cài dependency. PowerShell dùng `.venv\Scripts\Activate.ps1`; Bash dùng `source .venv/bin/activate` trên Linux/macOS hoặc `source .venv/Scripts/activate` trên Git Bash/Windows. Sau khi kích hoạt, chạy:

```bash
python -m pip install -r lab/config/requirements.txt
python lab/src/template.py
python lab/tools/test_lab.py lab/tests/autograder -q
```

Nếu PowerShell chặn activation, dùng trực tiếp `.venv\Scripts\python.exe` cho các lệnh Python. Starter smoke phải kết thúc không crash; test chức năng ban đầu chưa đạt vì các TODO chưa được làm. Pytest mặc định kiểm **bài học viên**.

## Cấu trúc và phạm vi chỉnh sửa

```text
README.md
docs/                # checkpoint, rubric, quy định, hướng dẫn và HTML offline
lab/                 # code, dữ liệu, cấu hình, test, công cụ và kết quả
report/individual/   # báo cáo cá nhân theo MSSV_HoTen.md
```

Chỉ sửa `lab/src/template.py`; giữ `pipeline_engine.py`, dữ liệu và bộ kiểm thử. Đọc [hướng dẫn](docs/student_guide.md), làm [bài tập](docs/exercises.md), rồi đối chiếu [luật](docs/RULES.md) và [cách nộp](docs/SUBMISSION.md).

## Hướng dẫn HTML offline và tự kiểm FROZEN

Mở [docs/guide/index.html](docs/guide/index.html) trực tiếp trong trình duyệt sau khi tải toàn bộ repo. Giữ index.html, styles.css và app.js cùng thư mục guide; không cần server, CDN hoặc Internet để đọc nội dung và dùng mô phỏng. Hướng dẫn gồm checkpoint, đề bài, rubric, luật, cách đặt tên và mẫu báo cáo. Xem [cách sử dụng](docs/visual-guide.md).

Trước khi chạy test và trước khi nộp, kiểm file khóa:

```bash
python lab/tools/check_frozen.py
```

FROZEN OK cho biết các file trong [lab/config/FROZEN.sha256](lab/config/FROZEN.sha256) khớp bản phát hành. Pytest cũng kiểm FROZEN trước khi thu thập test; nếu file khóa bị sửa/mất hoặc manifest hỏng, pytest dừng và chỉ rõ file cần khôi phục. Code học viên trong lab/src/template.py, báo cáo và results không nằm trong danh sách khóa.

## Giới hạn mô phỏng

Engine SQLite mô phỏng WAL, replication slot, Kafka và registry; không thay thế một lượt vận hành Postgres/Kafka/Debezium thật.
Xem [phạm vi và nguồn tham khảo](docs/references/README.md). Stretch chỉ đọc cấu hình Docker/dbt và không có điểm cộng riêng.

## Nguồn cấu trúc

Nguồn quy ước: [skeleton-lab](https://github.com/khvavuong/skeleton-lab) và [quy ước chung](https://docs.google.com/document/d/1B8_fm3z2rF3puF3ehDucY5ZThoDqWEu2QV7tPaaq13g/edit). Bài này dùng tên khóa K5, level L3/L4, Track2 và Day18 theo quy ước đã ghi trong đề.
Tên repo đề bài là `K5-L3L4-Track2-Day18-Data-Pipelines` theo quy ước trên.


## Bên trong thư mục lab

```text
lab/
├── src/             # chỉ sửa template.py khi làm bài
├── raw-data/        # dữ liệu tổng hợp
├── tests/           # autograder và kiểm tra biên/FROZEN
├── config/          # requirements.txt, pytest.ini, FROZEN.sha256
├── tools/           # chạy test, kiểm FROZEN, dựng HTML
└── results/         # log kiểm thử do học viên tạo
```

Code học viên nằm tại lab/src/template.py. Bộ test và dữ liệu được cấp giữ trong lab; hướng dẫn và quy định ở docs. Báo cáo vẫn dùng report/individual/MSSV_HoTen.md tại root repo để giữ quy ước nộp bài.

## Các lệnh thường dùng

```bash
python lab/tools/check_frozen.py
python lab/src/template.py
python lab/tools/test_lab.py lab/tests/autograder -q
python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
```

lab/tools/test_lab.py tự chọn lab/config/pytest.ini và root repo. Dùng lệnh này khi tự kiểm để có cùng cấu hình trên Windows và Linux; pytest luôn kiểm bài học viên trừ khi coach chọn reference trong bản supporter. Học viên chỉ sửa lab/src/template.py, báo cáo và kết quả theo docs/RULES.md.

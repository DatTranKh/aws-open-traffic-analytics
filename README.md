# Open Traffic Data Analysis with Spark on EMR and Athena

Đồ án cuối kỳ môn **Điện toán đám mây (Cloud Computing)** — Triển khai quy trình thu nạp, làm sạch, xử lý phân tán và phân tích dữ liệu giao thông đô thị quy mô lớn trên nền tảng **Amazon Web Services (AWS Academy Learner Lab)**.

## 1. Thông tin nhóm thực hiện
* **Nhóm:** Data & Analytics (Phase 1 — 4 tuần)
* **Thành viên 1:** Trần Tiến Đạt — MSSV: `24110198` *(Phụ trách Hạ tầng AWS, VPC/S3, EMR Cluster, Giám sát & Bảo mật)*
* **Thành viên 2:** Nguyễn Lê Anh Tuấn — MSSV: `[MSSV]` *(Phụ trách Dataset, PySpark ETL, Truy vấn Athena SQL & Trực quan hóa)*
* **Giảng viên hướng dẫn:** Huỳnh Xuân Phụng

---

## 2. Kiến trúc hệ thống & Luồng dữ liệu
Hệ thống áp dụng mô hình **Data Lake** tách biệt lưu trữ và tính toán trên Region `us-east-1`:
1. **Ingestion:** Dữ liệu NYC TLC Yellow Taxi (2019–2020, định dạng CSV, `≥ 5 GB`) và bảng `taxi_zone_lookup.csv` được lưu trữ trên **Amazon S3** (`raw/`, `lookup/`).
2. **Batch ETL:** Cụm **Amazon EMR** (`emr-6.15.0`, 1 Primary + 2 Core `m4.large`) thực thi ứng dụng **PySpark** (`scripts/traffic_etl.py`) để làm sạch dữ liệu lỗi, tạo đặc trưng thời gian/vận tốc và xuất dữ liệu chuẩn hóa dạng cột **Parquet** (`curated/`, `agg/`).
3. **Catalog & Query:** **AWS Glue Data Catalog** quản lý siêu dữ liệu; **Amazon Athena** thực hiện 10 truy vấn phân tích (`Q01`–`Q10`) độc lập hoàn toàn sau khi cụm EMR đã được hủy (`Terminated`).
4. **Monitoring & Security:** Giám sát qua **Amazon CloudWatch** & S3 Logs; áp dụng S3 Block Public Access, mã hóa SSE-S3, gắn nhãn `Project`/`Owner` và sử dụng quyền cấp sẵn `LabRole`/`LabInstanceProfile`.

---

## 3. Cấu trúc lưu trữ trên Amazon S3
Bucket: `s3://open-traffic-nyc-taxi-<ten-nhom>-2026/`
* `raw/` — Dữ liệu chuyến đi CSV thô (`≥ 5 GB`)
* `lookup/` — Bảng ánh xạ vùng địa lý `taxi_zone_lookup.csv`
* `scripts/` — Mã nguồn PySpark (`test_s3_access.py`, `traffic_etl.py`)
* `logs/` — Nhật ký vận hành của cụm EMR và Spark/YARN
* `curated/` — Dữ liệu chuyến đi đã làm sạch lưu dưới định dạng Parquet
* `agg/` — Các bảng tổng hợp phục vụ phân tích nhanh
* `athena-results/` — Kết quả truy vấn xuất ra từ Amazon Athena

---

## 4. Hướng dẫn triển khai nhanh
### Bước 1: Khởi tạo S3 Bucket và cấu trúc thư mục (Tuần 1)
```bash
bash scripts/w1_setup_s3.sh

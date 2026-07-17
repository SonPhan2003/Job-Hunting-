# Job Hunting Pipeline — Trạng thái 2026-07-17

## 1. Kiến trúc & lệnh hay dùng

### Containers (docker compose up -d)
- `job_pipeline_postgres` — PostgreSQL 17, port 5432
- `job_pipeline_airflow_webserver` — localhost:8080 (admin/admin hoặc giá trị .env)
- `job_pipeline_airflow_scheduler`

### Python envs
- **Host (.venv)**: dùng để chạy tay `python -m scraper.topdev`, streamlit, notifier
- **Container venv**: `/opt/venv-pipeline/bin/python` — tách biệt khỏi Airflow's Python
  - Reason: Airflow 2.9.1 pin SQLAlchemy < 2.0, project dùng DeclarativeBase (SA 2.0) → conflict không thể giải
  - dbt cũng trong venv này: `/opt/venv-pipeline/bin/dbt`

### dbt — luôn dùng flags này trong container
```bash
cd /opt/airflow/project/transform
/opt/venv-pipeline/bin/dbt run   --profiles-dir . --target-path /tmp/dbt_target
/opt/venv-pipeline/bin/dbt test  --profiles-dir . --target-path /tmp/dbt_target
/opt/venv-pipeline/bin/dbt build --profiles-dir . --target-path /tmp/dbt_target
/opt/venv-pipeline/bin/dbt deps  --profiles-dir .
```
- `--profiles-dir .` vì profiles.yml nằm trong transform/
- `--target-path /tmp/dbt_target` vì bind mount `.:/opt/airflow/project` làm UID 50000 (airflow) không ghi được vào `transform/target/` trên Windows host

### Project mount trong container
```
/opt/airflow/project/  → C:\Users\ADMIN\OneDrive\Desktop\DE\Job Hunting\
```

---

## 2. Trạng thái hiện tại (query thật 2026-07-17)

### bronze_jobs theo source
| source       | count |
|--------------|-------|
| itviec       | 38    |
| topdev       | 950   |
| vietnamworks | 107   |
| **TOTAL**    | **1095** |

### silver_jobs theo source
| source       | count |
|--------------|-------|
| itviec       | 22    |
| topdev       | 461   |
| vietnamworks | 56    |
| **TOTAL**    | **539** |

### Tổng quan
| metric                  | value |
|-------------------------|-------|
| Distinct companies      | 123   |
| IT jobs (is_it_job=true)| 196   |
| Total silver rows       | 539   |
| Mojibake in silver      | 0     |

> **Lưu ý:** 713 rows TopDev bị xóa khỏi bronze trước đó vì mojibake (bug encoding phát sinh khi đổi endpoint). Bronze topdev=950 phản ánh các lần scrape sạch sau khi fix. Checkpoint hiện tại: xem `.topdev_checkpoint`.

### dbt build
- **25/25 PASS** (5 models + 20 data tests)
- dbt_utils 1.2.0 đã cài (packages.yml) — dùng cho `unique_combination_of_columns`

### Airflow DAG: `job_hunting_pipeline`
- Schedule: `0 8,14,20 * * *`
- Tasks: `scrape_topdev` ┐ → `dbt_deps` → `dbt_run` → `dbt_test` → `telegram_notify`
         `scrape_itviec` ┘
- **6/6 tasks xanh** khi trigger thủ công (đã verify)

---

## 3. Quyết định đã chốt hôm nay + lý do

### 3a. Tách venv /opt/venv-pipeline
- Airflow 2.9.1 pin SQLAlchemy < 2.0 qua constraint file
- `storage/models.py` dùng `DeclarativeBase` (SQLAlchemy 2.0 API)
- Import error ngay khi `python -m scraper.topdev` chạy trong Airflow's Python
- Fix: build image với venv riêng, cài full `requirements.txt` vào `/opt/venv-pipeline`, BashOperator gọi `/opt/venv-pipeline/bin/python`

### 3b. dbt --target-path /tmp/dbt_target
- Bind mount `.:/opt/airflow/project` tạo thư mục `transform/target/` với owner = Windows user
- Container chạy UID 50000 (airflow) → PermissionError EACCES khi dbt ghi `partial_parse.msgpack`
- Fix: redirect target ra `/tmp/dbt_target` trong container — host và container mỗi bên có target riêng

### 3c. Ép UTF-8 trong BaseScraper._get()
- Scraper được đổi sang endpoint `/jobs/search` để hỗ trợ phân trang (gửi header `RSC: 1` để lấy raw RSC stream); endpoint này trả `Content-Type: text/x-component` không có charset, khác với `/viec-lam-it` cũ (`text/html; charset=utf-8`)
- RFC 2616: requests fallback ISO-8859-1 khi không có charset → toàn bộ Vietnamese UTF-8 bytes bị decode sai
- Pattern mojibake sinh ra: `ê` (U+00EA, UTF-8: C3 AA) → Ã (C3) + ª (AA); `ấ` (U+1EA5, E1 BA A5) → á + º + ¥
- Detection regex đúng: `[\xC0-\xFF][\x80-\xBF]` (Latin-1 char followed by UTF-8 continuation lookalike)
  - KHÔNG dùng `LIKE '%Ã%'` vì Ã là chữ Việt hợp lệ: NHÃN, MÃ, XÃ → false positive
- Fix: `resp.encoding = "utf-8"` trong `BaseScraper._get()` (base.py:36), không sửa riêng topdev.py
- 713 rows bronze bị xóa (scraped_at=hôm nay, toàn bộ từ trước fix), cần backfill lại

### 3d. Xóa macro fix_enc
- Macro dùng guard `LIKE '%Ã%'` → SAI (Ã hợp lệ trong NHÃN, MÃ)
- Sau đó vá thành control char `[\x80-\x9F]` → SAI (chỉ bắt chữ HOA, bỏ sót chữ thường)
- Principle: scraper đã sửa gốc → data sạch từ đầu → không cần heal ở Silver
- Macro fix_enc.sql đã XÓA. silver_jobs.sql đọc thẳng `raw_data->>'field'`

### 3e. dbt test: sửa gốc ở Silver thay vì nới test
- Level lạ: passthrough branch `then raw_data->>'level'` đổi thành `then 'Unknown'` để giá trị lạ tương lai không lọt qua âm thầm (không thêm nhánh mojibake — scraper đã sạch, silver_jobs.sql không còn nhánh nào match `%Æ°%` hay `%phÃ²ng%`)
- `unique(company)` sai grain: `gold_company_hiring` GROUP BY (company, source) → 1 công ty nhiều nguồn là hợp lệ → đổi sang `dbt_utils.unique_combination_of_columns([company, source])`

---

## 4. Nguyên tắc BẮT BUỘC

```
KHÔNG docker compose down -v    → xóa volume postgres_data → mất toàn bộ data
KHÔNG nới accepted_values       → sửa gốc ở silver_jobs.sql
KHÔNG detect mojibake bằng '%Ã%' → dùng '[\xC0-\xFF][\x80-\xBF]'
KHÔNG chạy psql từ PowerShell với Unicode range trong string → dùng docker exec -it psql interactive
KHÔNG dùng $? trong nháy kép qua docker exec từ PowerShell
    → shell ngoài expand $? trước khi vào container → luôn báo exit code của PowerShell (0), không phải Python
    → dùng nháy đơn: docker exec container bash -c 'cmd; echo EXIT=$?'
    → Đây là lỗi làm mutation test báo EXIT=0 sai, che giấu bug itviec silent success
```

---

## 5. Nợ kỹ thuật đã nhận diện, chưa sửa

### Đã sửa

| # | Vấn đề | Ghi chú |
|---|--------|---------|
| 1 | ~~Scraper không `sys.exit(1)` khi ingest 0 job~~ | **ĐÃ SỬA** — cả `itviec.py` và `topdev.py` |
| 10 | ~~`scrape_itviec` nuốt exception, exit 0 khi API không reach được~~ | **ĐÃ SỬA** — `raise` thay vì `return []`; `docker-compose.yml` thêm `crawljobs_crawljobs_network` external + `JOBS_API_URL=http://crawljobs_api:80/...` |

---

### Ưu tiên CAO — cụm "định nghĩa job mới", sửa CHUNG

> Ba nợ này trả lời cùng một câu hỏi — "job mới phù hợp được định nghĩa thế nào". Sửa riêng lẻ sẽ phải sửa lại.

| # | Vấn đề | File | Ảnh hưởng |
|---|--------|------|-----------|
| 7 | `scraped_date = current_date` trong bot bằng với "job còn active hôm nay", không phải "job mới" | `notifier/telegram_bot.py`, `transform/models/silver/silver_jobs.sql` | Bot dùng `scraped_date = current_date` (không phải `first_seen_at`). `scraped_date` = ngày scrape gần nhất → mọi job còn active đều thoả mãn điều kiện mỗi ngày. BẰNG CHỨNG: funnel đếm 529 "job mới hôm nay" trên tổng 526 rows silver — gần như toàn bộ DB. `first_seen_at` trong silver cũng sai (= `scraped_at` của bản mới nhất, không phải cũ nhất — DISTINCT ON ORDER BY DESC). Định nghĩa đã chốt ("job mới = lần đầu xuất hiện") không được thực thi ở bất kỳ đâu. Hiện `notification_log` gánh thay — đang phải làm việc của bộ lọc "job mới", nên bảng sẽ phình vô hạn. FIX: (1) silver_jobs.sql: `first_seen_at = min(scraped_at) OVER (PARTITION BY source, source_id)`; thêm `last_seen_at = max(scraped_at) OVER (...)`. (2) telegram_bot.py: đổi `scraped_date = current_date` → `first_seen_at::date = current_date`. `notification_log` quay về đúng vai lưới an toàn cho Airflow retry. |
| 8 | DAG schedule chạy theo UTC, không phải giờ VN | `dags/job_hunting_pipeline.py` | `'0 8,14,20 * * *'` thực chất chạy 15:00 / 21:00 / 03:00 giờ VN. Alert 3h sáng vô dụng. XÁC NHẬN: `max(scraped_at)=2026-07-16 00:32 UTC = 7:32 VN`. FIX: `start_date=pendulum.datetime(..., tz="Asia/Ho_Chi_Minh")`. LƯU Ý: phải fix chung với nợ #7 — đổi timezone làm ranh giới ngày dịch 7 tiếng, mà `current_date` trong bot phụ thuộc ranh giới đó. |
| 13 | `level = NULL` → ba tầng, ba cách map, ba tên gọi | `transform/models/silver/silver_jobs.sql`, `transform/models/gold/gold_jobs_by_level.sql`, `dashboard/app.py`, `notifier/telegram_bot.py` | CASE trong silver kết thúc `else null`. Hậu quả: (1) bot dùng `MATCH_LEVEL` chứa `'Unknown'` nhưng `NULL IN ('Unknown')` = NULL ≠ TRUE → bỏ sót im lặng; (2) gold_jobs_by_level tự map NULL → 'Unknown' để hiện pie chart; (3) dashboard map NULL → 'Chưa rõ'; (4) bảng chi tiết hiện "None". Ba tầng, ba cách gọi cùng một thứ — vi phạm nguyên tắc "1 tầng, 1 nguồn sự thật". Không có test nào bắt được: level không có `not_null` test, `accepted_values` bỏ qua NULL mặc định → dbt xanh mà mọi consumer tự xử lý riêng. FIX: đổi `else null` → `else 'Unknown'` trong CASE của silver_jobs.sql (1 chỗ), bỏ map riêng ở gold/dashboard/bot. Thêm `not_null` test cho level. |

---

### Còn lại

| # | Vấn đề | File | Ảnh hưởng |
|---|--------|------|-----------|
| 2 | Service `dbt` cũ trong docker-compose.yml (profile: dbt) | `docker-compose.yml` | Thừa, gây nhầm — đã có venv trong Airflow |
| 3 | `profiles.yml` hardcode `host: postgres` | `transform/profiles.yml` | Không chạy dbt tay từ Windows host được (cần `localhost`) |
| 4 | HTML entity `&amp;` chưa unescape | `scraper/itviec.py _normalise()` và `scraper/topdev.py _normalise()` | Title hiện "Data Processing &amp; Acquisition" thay vì "&". Nguồn gốc từ API anh trai (response JSON đã chứa `&amp;`), không phải TopDev tạo ra — cần unescape ở cả 2 scraper. |
| 5 | `_resolve()` silently cắt data khi depth > 5 | `scraper/topdev.py` | Nested RSC refs sâu mất data không log |
| 6 | `dbt_deps` chạy trong DAG (3 lần/ngày) thay vì lúc build image | `Dockerfile.airflow`, `dags/job_hunting_pipeline.py` | Pipeline phụ thuộc GitHub + git binary mỗi lần chạy. dbt_utils là dependency cố định, đúng ra nên `dbt deps` lúc build image (như pip install), rồi bỏ task `dbt_deps` khỏi DAG. Hiện tại: GitHub sập hoặc thiếu git → `dbt_deps` đỏ → `dbt_run` không chạy dù code và data đều ổn. |
| 9 | `catchup=False` vẫn chạy bù interval gần nhất khi scheduler khởi động lại | `dags/job_hunting_pipeline.py` | Bật Docker sau khi tắt qua đêm → DAG trigger ngay. Hành vi ĐÚNG của Airflow, ghi lại để không nhầm là bug. |
| 11 | crawljobs_api crash khi `docker start` lại | `Program.cs:26` repo CrawlJobs | `Migrate()` chạy migration chứa `CREATE DATABASE`, DB đã tồn tại → SqlException 1801 "Database CrawlJobsDb already exists" → exit 255. Container chỉ chạy được 1 lần; `docker compose up -d` từ thư mục CrawlJobs thì lên được. Đã báo anh trai. Ngoài tầm kiểm soát repo này — README cần ghi itviec/vietnamworks là optional source, cần crawljobs stack chạy trước. |
| 12 | API trả `salary: 0` thay vì null khi không có lương | `scraper/itviec.py` | Vi phạm nguyên tắc "Silver giữ NULL thay vì fill giá trị giả" (đã áp dụng cho TopDev). Cần kiểm tra `silver_jobs.salary_raw` của itviec/vietnamworks đang lưu gì — nếu là "0" thì Gold aggregate `COUNT(*) FILTER (WHERE salary_raw IS NOT NULL)` sẽ đếm sai. |
| 14 | Default credential trong `docker-compose.yml` | `docker-compose.yml` | `${POSTGRES_PASSWORD:-jobpipeline}` và `${AIRFLOW_PASSWORD:-admin}` — nếu ai clone repo mà quên set `.env` thì chạy với password mặc định công khai đọc được từ repo. Chấp nhận được cho local dev, nhưng phải bỏ default (để compose fail nếu thiếu biến) trước khi deploy bất kỳ đâu ngoài máy cá nhân. |
| 15 | `gold_top_skills` bị 1 công ty chi phối | `transform/models/gold/gold_top_skills.sql` | Logic ĐÚNG (có filter `is_it_job`). Nhưng MBBANK đăng 42/196 IT jobs (21%), mỗi job gắn domain skills ngân hàng ("Ngân Hàng", "Core Banking", "Tài Chính") → chúng chiếm top chart, che mất skill kỹ thuật thật (Python, SQL, AWS). Chart đúng nhưng gây hiểu nhầm về chất lượng data. Hướng cân nhắc (chưa chốt): đếm distinct company per skill thay vì job count; hoặc thêm cột `company_count` để lộ mức tập trung; hoặc để dashboard cho user tự exclude công ty. |

---

## 6. Việc còn lại

### Đã xong
- [x] **Commit**: 6 commits tách theo nhóm, đã push (`fix(notifier)`, `feat(airflow)`, `fix(dbt)`, `fix(scraper)` x2, `chore`)
- [x] **README**: viết lại hoàn toàn — mermaid diagram, 4 screenshots trong `docs/images/`, Design Decisions section, Roadmap thay Build Phases
- [x] **CV**: cập nhật 6 bullet với số liệu thật (539 jobs, 196 IT, 123 companies, 3 sources)

### Ưu tiên cao — làm CHUNG (nợ #7, #8, #13)
- [ ] `silver_jobs.sql`: sửa `first_seen_at = min(scraped_at) OVER (PARTITION BY source, source_id)`; thêm `last_seen_at`
- [ ] `silver_jobs.sql`: đổi `else null` → `else 'Unknown'` trong CASE level; thêm `not_null` test
- [ ] `telegram_bot.py`: đổi `scraped_date = current_date` → `first_seen_at::date = current_date`
- [ ] `dags/job_hunting_pipeline.py`: đổi sang `pendulum.datetime(..., tz="Asia/Ho_Chi_Minh")`

### Còn lại
- [ ] Backfill TopDev từ page 61 (checkpoint hiện tại = 60, còn ~274 pages)
- [ ] `dbt docs generate` + serve để xem lineage
- [ ] Deploy Streamlit dashboard (hiện chạy tay, cân nhắc thêm vào docker-compose)
- [ ] GitHub Actions CI/CD (chạy pytest + dbt build trên mỗi PR)

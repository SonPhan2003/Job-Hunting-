# Job Hunting Pipeline — Trạng thái 2026-07-18

> ⚠️ **Số liệu có hạn sử dụng.** Chạy lại mục 2.0 trước khi dùng cho CV/phỏng vấn.
> Đã trả giá 2 lần: tài liệu đúng lúc viết, sai sau khi code đổi, không test nào bắt được.

---

## 1. Kiến trúc & lệnh hay dùng

### Containers (docker compose up -d)
- `job_pipeline_postgres` — PostgreSQL 17, port 5432
- `job_pipeline_airflow_webserver` — localhost:8080
- `job_pipeline_airflow_scheduler`

### Python envs
- **Host (.venv)**: chạy tay `python -m scraper.topdev`, streamlit, notifier
- **Container venv**: `/opt/venv-pipeline/bin/python` — tách biệt khỏi Airflow's Python
  - Reason: Airflow 2.9.1 pin SQLAlchemy < 2.0, project dùng `DeclarativeBase` (SA 2.0) → conflict không thể giải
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
- `--target-path /tmp/dbt_target` vì bind mount làm UID 50000 (airflow) không ghi được vào `transform/target/` trên Windows host

### ⭐ Lệnh verify CHUẨN — bắt buộc (nợ #27)

```bash
# pytest — CHẠY CẢ THƯ MỤC tests/, KHÔNG BAO GIỜ chỉ 1 file
docker exec job_pipeline_airflow_scheduler bash -c \
  'cd /opt/airflow/project && /opt/venv-pipeline/bin/python -m pytest tests/ -q 2>&1 | tail -5'

# scraper end-to-end — NHÁY ĐƠN
docker exec job_pipeline_airflow_scheduler bash -c \
  'cd /opt/airflow/project && /opt/venv-pipeline/bin/python -m scraper.topdev; echo EXIT=$?'
```

**Quy trình commit:** implement → `pytest tests/` xanh TOÀN BỘ (TRƯỚC commit) → `git add` từng file (KHÔNG `git add .`) → commit.

### Project mount trong container
```
/opt/airflow/project/  → C:\Users\ADMIN\OneDrive\Desktop\DE\Job Hunting\
```

---

## 2. Trạng thái hiện tại

### 2.0 Query phải chạy lại trước khi dùng số

```sql
SELECT source, count(*) FROM silver_jobs GROUP BY source ORDER BY source;
SELECT count(*), count(DISTINCT company), count(*) FILTER (WHERE is_it_job) FROM silver_jobs;
SELECT source, count(*), max(scraped_at) FROM bronze_jobs GROUP BY source ORDER BY source;
SELECT source, count(*) AS total,
       count(*) FILTER (WHERE coalesce(location,'')='') AS missing
FROM silver_jobs GROUP BY source ORDER BY source;
```

### 2.1 Số liệu (query thật 2026-07-17, sau fix RSC)

**silver_jobs**

| source | count | thiếu location | % thiếu |
|---|---|---|---|
| itviec | 31 | 0 | 0% |
| topdev | 533 | 25 | 4.7% |
| vietnamworks | 80 | 1 | 1.3% |
| **TOTAL** | **644** | **26** | 4.0% |

**Tổng quan**

| metric | value |
|---|---|
| Total silver rows | **644** |
| Distinct companies | **150** |
| IT jobs (`is_it_job`) | **257** |
| Mojibake trong silver | **0** |

**bronze_jobs**

| source | count | max(scraped_at) UTC |
|---|---|---|
| itviec | 64 | 2026-07-17 14:00:01 |
| topdev | 1,411 | 2026-07-17 14:00:58 |
| vietnamworks | 177 | 2026-07-17 14:00:01 |
| **TOTAL** | **1,652** | |

**bronze topdev theo ngày — bảng quyết định**

| Ngày | Total rows | Missing location | % |
|---|---|---|---|
| 2026-07-03 | 15 | 15 | **100%** |
| 2026-07-09 | 19 | 19 | **100%** |
| 2026-07-13 | 15 | 15 | **100%** |
| 2026-07-15 | 450 | 450 | **100%** |
| 2026-07-16 | 451 | 451 | **100%** |
| **2026-07-17** | **461** | **0** | **0%** ← sau fix |

**Chất lượng khác**

| metric | value |
|---|---|
| dbt build | **25/25 PASS** (5 models + 20 data tests) |
| pytest | **42 PASS** (27 parser + 12 RSC + 3 encoding) |
| Airflow DAG | 6 task, schedule `0 8,14,20 * * *` **UTC** (nợ #8) |

**Kiểm tra chéo — các con số độc lập tự khớp:**
```
461 (silver topdev trước sự cố) + 14 (job mới run đầu 17/7) = 475
475 + 11 (job mới run 14:00 UTC 17/7)                      = 486 ✓
bronze topdev: 15+19+15+450+451 = 950 legacy; +461 (17/7)  = 1,411 ✓
silver topdev 486 = 450 (scrape 17/7 run 1) + 11 (run 2) + 25 (mồ côi) ✓
missing_location AND NOT seen_today = 25 ✓
has_location AND NOT seen_today     = 0  ✓
```

---

## 3. Timeline sự cố — TopDev đổi format RSC

| Thời điểm (UTC) | Sự kiện |
|---|---|
| Jul 16 02:39–02:41 | `manual__2026-07-16T02:39` → **SUCCESS**, scrape 450 jobs (format cũ) |
| Jul 16 03:05–03:08 | `manual__2026-07-16T03:05` → **SUCCESS**, scrape 450 jobs (format cũ) |
| **Jul 16 03:08:22** | ⬅️ **LAST SUCCESS** |
| Jul 16 03:08 – 08:00 | **Cửa sổ TopDev deploy format mới — 4h51m** (= 10:08–15:00 giờ VN) |
| **Jul 16 08:00:01** | ⬅️ **FIRST FAIL** — attempt=1, `0 ok / 0 fail` ngay page 1 |
| Jul 16 08:00 – Jul 17 03:00 | ~6 DAG run fail liên tiếp. **Không ai được báo** |
| Jul 17 ~03:00 | Phát hiện thủ công (mở Airflow UI) |
| Jul 17 03:14 | Probe: response 945KB, `__next_f` = 0 occurrence, jobs vẫn trong body |
| Jul 17 | Fix 3 hàm + 12 test mutation-verified + 3 commit |
| Jul 17 14:00:58 | Scheduled run xanh, scrape 461 jobs, location 100% |

### 🔴 MTTD — hệ thống ≠ con người

| | itviec silent success | TopDev format change |
|---|---|---|
| **Hệ thống** phát hiện | ❌ Không bao giờ (xanh giả) | ✅ ~1 chu kỳ (task đỏ ngay) |
| **Con người** phát hiện | 25 giờ | **~19 giờ** |

`sys.exit(1)` hoạt động đúng — task đỏ từ 08:00 ngày 16. Nhưng **không có `on_failure_callback`**; Telegram bot chỉ gửi digest job, không gửi alert lỗi. Task hét vào khoảng không 19 tiếng, 6 lần fail, cho đến khi tình cờ mở UI.

> **Fail loud chỉ có giá trị nếu có người đang nghe.** → nợ #31

### Root cause
TopDev bỏ wrapper `self.__next_f.push([1, "escaped_json"])`, trả **RSC stream trực tiếp** dạng `hex_id:value` lines. **Đổi HAI thứ cùng lúc:**
1. Bỏ wrapper vận chuyển → `_extract_rsc_text()` trả `""`
2. Dời job data từ **top-level ref entry** vào **prop lồng trong React element tree** → `_JOB_START` regex không bao giờ match

Chuỗi lỗi: `_extract_rsc_text()` → `""` → `_extract_jobs_raw("")` → 0 match → `jobs = []` → `sys.exit(1)` → task đỏ.

**Suy đoán (chưa chứng minh):** đổi cả wrapper lẫn cách serialize payload cùng lúc giống dấu hiệu **nâng cấp Next.js version**, không phải cố tình chống scraper.

### ⭐ Failure mode này đã được viết ra TRƯỚC khi xảy ra
Notes phỏng vấn (mục 5): *"Nếu đổi tên `__next_f` → `_extract_rsc_text` trả 0 chunk → `sys.exit(1)` ở scraper, task đỏ ngay."*
Quyết định 3: *"dễ vỡ nếu TopDev đổi cấu trúc Next.js — đã bù bằng warning log + `sys.exit(1)`"*.

Nó xảy ra **đúng như mô tả**. Cơ chế phòng thủ hoạt động đúng — nhưng thiếu mắt xích cuối (#31).

### Phân tầng — vì sao gãy được mà data không mất
| Tầng | Ví dụ | Số phận Jul 16 |
|---|---|---|
| Trình bày (HTML/CSS) | `<div class="job-card">` | (không dùng) |
| Vận chuyển | `__next_f.push()` wrapper | ❌ Chết |
| Vị trí data | top-level entry → nested prop | ❌ Chết |
| **Hình dạng data** | `{"id":N,"title":"..."}` | ✅ **Sống** |
| Ngữ nghĩa | "job có title + company" | ✅ Sống |

Neo càng sâu càng bền. Selenium/Playwright neo vào tầng 1 (giòn nhất) → **Quyết định 3 vẫn đúng**.

### Fix — 3 hàm
| Hàm | Thay đổi |
|---|---|
| `_extract_rsc_text()` | Giữ **cả 2 format**: (a) có `__next_f` → nhánh legacy + unescape, log `"RSC format: legacy (N chunks)"`; (b) không có → trả body as-is, log `"RSC format: raw stream"`; (c) không khớp cả hai → **raise** |
| `_extract_jobs_raw()` | Nhánh mới khi `_JOB_START` ra 0 match: tìm mọi `"jobs":[`, parse bằng `json.JSONDecoder().raw_decode()` (KHÔNG tự đếm ngoặc — title kiểu `"Senior Dev [HN] (Upto 2000$)"` phá bộ đếm), chọn occurrence đầu tiên có `arr[0]["title"]` là string. **Log liệt kê MỌI occurrence** |
| `_normalise()` | `addresses` là **list** (legacy) → logic cũ; là **dict** có `address_region_list` (format mới) → dùng thẳng chuỗi đã ghép; shape lạ → **log WARNING** |

### Commits
| Hash | Nội dung |
|---|---|
| `de8e345` | `fix(scraper): support TopDev raw RSC stream format (2 formats, fail loud)` |
| `f7a29e6` | `test(scraper): RSC format regression tests + mutation-verified` |
| `4b8a1c7` | `test(scraper): sửa 2 legacy test kỳ vọng behavior cũ` |

⚠️ Tại `f7a29e6`, `pytest tests/` thực tế **2 failed / 40 passed** (verify bằng `git worktree`) — nợ #27.

---

## 4. 🔴 `location` rỗng 100% suốt vòng đời project

### Sự thật
**950 row, 5 ngày, 100% thiếu `location`** — từ ngày scrape đầu tiên (03/07). TopDev chiếm ~85% silver. Fix RSC hôm 17/7 **vô tình sửa một bug tồn tại 2 tuần**, trong lúc đang chữa chuyện khác.

25 row "thiếu location" hiện tại **không phải job cá biệt hỏng** — là **mảnh sót của bug toàn phần**, chỉ còn thấy vì không được scrape lại (nợ #26).

### ⭐ Vì sao 20 dbt test + 42 pytest không bắt được

**KHÔNG PHẢI** vì `""` đánh bại `not_null`. Mà vì:

> **`schema.yml` chưa từng có test nào cho `location`.** Không `not_null`, không `accepted_values`.

Nhưng `""` vẫn là bẫy — **bẫy đặt sẵn cho người đi sửa**:

```
Ai đó thêm `not_null` cho location  →  test PASS (vì "" ≠ NULL)
  → tick ô "đã validate location"
    → 25 row rỗng vẫn nằm đó
      → yên tâm sai
```

**`not_null` là TEST SAI** — job có thể thật sự không có location. Test đúng phải bắt được failure mode thật (*"cột rỗng âm thầm gần như toàn bộ"*):

```sql
-- tests/assert_location_coverage.sql (singular test)
select source, count(*) as total,
       count(*) filter (where coalesce(location,'') = '') as missing
from {{ ref('silver_jobs') }}
group by source
having count(*) filter (where coalesce(location,'') = '')::float / count(*) > 0.5
```

Test này **đã đỏ từ 03/07**. `not_null` thì không bao giờ.

### Consumer — ai dùng `location`? (nợ #30, đã trả lời)
| Consumer | Dùng? | Cách dùng |
|---|---|---|
| `dashboard/app.py:38` | ✅ **CÓ** | `SELECT ... location` từ silver_jobs; hiển thị cột "Địa điểm" trong `st.data_editor` (dòng 295, 317, 322) |
| `notifier/telegram_bot.py` | ❌ | không có `location` |
| `transform/models/gold/*.sql` | ❌ | không model nào group by / filter |
| `transform/models/silver/schema.yml` | ❌ | **không có test nào** |

**Hậu quả thật:** dashboard hiển thị cột "Địa điểm" **trống cho ~85% dòng suốt 2 tuần** (topdev = 461/539 silver rows). Không phải 26 dòng — 26 là con số **sau khi fix**. Không ai thấy vì không có test và không ai nhìn kỹ cột đó.

### Bug KHÔNG ở tầng silver/schema
Bảng location theo 3 source (mục 2.1) bác bỏ giả thuyết đó: **itviec 0/26 rỗng** — sạch hoàn toàn. Chỉ topdev bị (25 row legacy). **vietnamworks 1/70** là hiện tượng riêng → nợ #32.

### Hai nhánh legacy — chất lượng bằng chứng KHÁC HẲN, đừng gộp

| Nhánh legacy | Bằng chứng | Kết luận |
|---|---|---|
| `_extract_rsc_text` — `__next_f` wrapper | **Chạy đúng trong production 2 tuần** (950 job scrape thật) | ✅ Code sống, giữ là đúng |
| `_normalise` — `addresses` là `list` | **100% không bao giờ trả location ≠ ""** trong production | ❌ **Chưa bao giờ hoạt động** |

Không được nói nhánh `list` "đúng về logic" — đúng so với **cái gì?** Shape `addresses` legacy **không ai biết** (nợ #24 vứt mất bằng chứng). Nó chỉ đúng so với **shape do fixture tưởng tượng ra**.

### 🔴 Fixture đang chứng nhận cho code hỏng
Test synthetic `addresses = [{"city": "Hà Nội"}]` → `location = "Hà Nội"` → **PASS xanh**.
Nhánh đó **chưa bao giờ chạy được trong production**.

**Fixture đã phát minh ra một thế giới nơi code hoạt động.** Test xanh, branch chết, 2 tuần không ai biết → nợ #25.

---

## 5. Mutation test — bằng chứng, không phải niềm tin ⭐

Bộ test ban đầu **10/10 xanh**. Mutation test cho thấy nó **không bảo vệ đúng chỗ nguy hiểm nhất**:

| # | Mutation | Trước (10 tests) | Sau (12 tests) |
|---|---|---|---|
| M1 | `_extract_rsc_text` raw branch → `""` | ĐỎ | ĐỎ |
| M2 | `_extract_jobs_raw` bỏ raw branch | ĐỎ | ĐỎ |
| **M3** | **`_extract_jobs_raw` chọn occurrence CUỐI thay vì ĐẦU** | **XANH ← GAP** | **ĐỎ** |
| M4 | `_normalise` bỏ nhánh dict | ĐỎ | ĐỎ |
| M5 | `_extract_rsc_text` garbage → `""` thay vì raise | ĐỎ | ĐỎ |
| M6 | Xoá nhánh `elif addresses_raw is not None` (log WARNING) | — | ĐỎ |
| M7 | Nhánh (c) từ `raise` → `return ""` | — | ĐỎ |

**M3 là phát hiện quan trọng nhất về test.** Mutation "chọn occurrence cuối" = **lấy nhầm 12 job featured sidebar thay vì 15 job thật** → `exit 0`, task xanh, data sai (nợ #20 — failure mode nguy hiểm nhất của fix này). Bộ test 10/10 xanh **không hề bảo vệ nó**.

Nguyên nhân gap: fixture chỉ có **1 occurrence** → `first == last` → mutation thành no-op. **Fixture không đủ đa dạng để phân biệt đúng/sai.** Đã thêm `RAW_STREAM_MULTI`.

### Fixtures
| File | Bản chất |
|---|---|
| `tests/fixtures/topdev_rsc_real_envelope_2jobs.txt` | **Envelope verbatim** từ TopDev 2026-07-17 (RSC header + `["$","$L20",null,{"jobs":[...]}]`); **job dicts re-encoded** bằng `json.dumps`, giữ đủ **47 keys** (dropped=[], added=[]). ~23KB |
| Legacy `__next_f` | **SYNTHETIC** — format cũ biến mất trước khi file test tồn tại (#25) |
| Multi-occurrence | **SYNTHETIC** — cho M3 |

⚠️ Fixture bảo vệ **HỒI QUY**, **không** bắt được format change. Cái bắt format change là `RuntimeError` → `exit(1)` ở production.

### Hành vi im lặng còn lại — đã rà, chấp nhận được
| Test | Hành vi | Đánh giá |
|---|---|---|
| `test_all_bad_chunks_still_no_crash` | `text=""`, `ok=0`, `fail=3` | ✅ Format nhận dạng ĐÚNG, chỉ mọi chunk JSON invalid |
| `test_truncated_json_logs_warning_and_skips` | `jobs=[]`, log warning | ✅ Lỗi TỪNG JOB. Mọi job fail → `jobs=[]` → `sys.exit(1)` bắt ở `main()` |
| `test_missing_slug_logs_warning` | warning, skip | ✅ Tương tự |

**Không còn test nào document hành vi im lặng ở TẦNG FORMAT.**

---

## 6. Nguyên tắc BẮT BUỘC

```
KHÔNG docker compose down -v      → xóa volume postgres_data → mất toàn bộ data
KHÔNG nới accepted_values         → sửa gốc ở silver_jobs.sql
KHÔNG detect mojibake bằng '%Ã%'  → dùng '[\xC0-\xFF][\x80-\xBF]'
KHÔNG chạy psql từ PowerShell với Unicode range trong string
                                  → dùng docker exec -it psql interactive
KHÔNG dùng $? trong nháy kép qua docker exec từ PowerShell
    → shell ngoài expand $? trước → luôn báo exit code của PowerShell (0)
    → dùng nháy đơn: docker exec container bash -c 'cmd; echo EXIT=$?'

KHÔNG chạy pytest 1 file rồi báo như toàn bộ suite   → luôn `pytest tests/`
KHÔNG tin test xanh                                  → mutation test: chứng minh nó ĐỎ được
KHÔNG xoá assertion vì khó test                      → sửa cách viết test
     (loguru cần bridge: logger.add(caplog.handler, ...))
KHÔNG tự chế fixture bằng json.dumps rồi gọi là "real"
     → fixture tự chế có thể CHỨNG NHẬN cho code chưa bao giờ chạy được
KHÔNG dùng "" làm sentinel cho "không biết"          → dùng NULL
     → "" làm not_null test PASS → bẫy đặt sẵn cho người đi sửa (mục 4)
KHÔNG đo trạng thái SAU FIX rồi kể như trạng thái LÚC CÓ BUG
KHÔNG phát biểu nguyên nhân khi bằng chứng đã bị vứt  → nói "không xác định được"
```

---

## 7. Nợ kỹ thuật

### Đã sửa
| # | Vấn đề | Ghi chú |
|---|--------|---------|
| 1 | ~~Scraper không `sys.exit(1)` khi ingest 0 job~~ | ĐÃ SỬA — `itviec.py` + `topdev.py` |
| 10 | ~~`scrape_itviec` nuốt exception, exit 0~~ | ĐÃ SỬA — `raise` thay `return []` |
| 19 | ~~PROGRESS ghi checkpoint=60 mâu thuẫn `resume=False`~~ | ĐÃ SỬA — checkpoint là dead code |
| 28 | ~~2 test cũ đang BẢO VỆ bug~~ | ĐÃ SỬA `4b8a1c7` + M7 verify ĐỎ |
| 30 | ~~`location` có ai dùng không?~~ | ĐÃ TRẢ LỜI — dashboard CÓ dùng (mục 4) |

---

### Ưu tiên CAO — cụm "định nghĩa job mới", sửa CHUNG (#7, #8, #13, #21)

> #7/#8/#13 trả lời cùng câu hỏi *"job mới phù hợp được định nghĩa thế nào"*.
> **#21 nhập cụm** — cùng họ lỗi "sentinel sai làm test mù" với #13.

| # | Vấn đề | File | Ảnh hưởng |
|---|---|---|---|
| 7 | `scraped_date = current_date` = "job còn active hôm nay", không phải "job mới" | `notifier/telegram_bot.py`, `silver_jobs.sql` | Funnel đếm 529 "job mới hôm nay" / 526 rows silver. `first_seen_at` cũng sai. `notification_log` đang gánh vai bộ lọc → phình vô hạn. **FIX:** (1) `first_seen_at = min(scraped_at) OVER (PARTITION BY source, source_id)`, thêm `last_seen_at`; (2) bot đổi sang `first_seen_at::date = current_date` |
| 8 | DAG schedule chạy theo UTC | `dags/job_hunting_pipeline.py` | `'0 8,14,20 * * *'` = 15:00/21:00/03:00 giờ VN. Alert 3h sáng vô dụng. **FIX:** `start_date=pendulum.datetime(..., tz="Asia/Ho_Chi_Minh")`. Phải fix chung #7 — timezone dịch ranh giới ngày 7 tiếng |
| 13 | `level = NULL` → ba tầng, ba cách map, ba tên gọi | `silver_jobs.sql`, `gold_jobs_by_level.sql`, `dashboard/app.py`, `telegram_bot.py` | `else null`. Bot `NULL IN ('Unknown')` = NULL ≠ TRUE → bỏ sót im lặng. **FIX:** `else 'Unknown'` ở silver (1 chỗ), bỏ map riêng ở gold/dashboard/bot |
| 21 | 🔴 **`location = ""` thay vì NULL** | `scraper/topdev.py` `_normalise()`, `schema.yml` | Vi phạm Quyết định 4. `""` làm **test tương lai** PASS sai (mục 4). **FIX:** (1) trả `None` thay `""`; (2) thêm **singular test coverage** (KHÔNG phải `not_null` — job có thể thật sự không có location) |

> 🔴 **CẢNH BÁO khi sửa #7 — xác nhận bằng code (`silver_jobs.sql:128-131`):**
> ```sql
> select distinct on (source, source_id) *
> from parsed order by source, source_id, first_seen_at desc
> ```
> `first_seen_at` ở tầng `parsed` chỉ là **alias của `scraped_at`** → `ORDER BY` hiện hoạt động đúng.
> Đổi sang `min(scraped_at) OVER (...)` → **mọi row trong partition có `first_seen_at` GIỐNG HỆT NHAU** → `ORDER BY` mất tác dụng → Postgres chọn row tuỳ ý → **silver kẹt data cũ, im lặng, `unique_combination` vẫn PASS**.
> **PHẢI đổi `ORDER BY` sang `scraped_at desc`**; `first_seen_at`/`last_seen_at` tính bằng window function riêng.

---

### Còn lại — nợ cũ

| # | Vấn đề | File | Ảnh hưởng |
|---|---|---|---|
| 2 | Service `dbt` cũ trong compose (profile: dbt) | `docker-compose.yml` | Thừa, gây nhầm |
| 3 | `profiles.yml` hardcode `host: postgres` | `transform/profiles.yml` | Không chạy dbt tay từ Windows host |
| 4 | HTML entity `&amp;` chưa unescape | `scraper/itviec.py`, `topdev.py` | Title hiện "Data Processing &amp; Acquisition" |
| 5 | `_resolve()` silently cắt data khi `depth > 5` | `scraper/topdev.py` | Nested RSC refs sâu mất data không log |
| 6 | `dbt_deps` chạy trong DAG (3 lần/ngày) | `Dockerfile.airflow`, `dags/` | GitHub sập → `dbt_deps` đỏ → `dbt_run` không chạy dù code + data ổn |
| 9 | `catchup=False` vẫn chạy bù interval gần nhất | `dags/` | Hành vi ĐÚNG của Airflow, ghi để không nhầm là bug |
| 11 | crawljobs_api crash khi `docker start` lại | `Program.cs:26` repo CrawlJobs | `Migrate()` chạy `CREATE DATABASE` trên DB đã tồn tại → exit 255. Đã báo anh trai. Ngoài tầm repo này |
| 12 | API trả `salary: 0` thay vì null | `scraper/itviec.py` | Vi phạm Quyết định 4 — **cùng họ #21** |
| 14 | Default credential trong compose | `docker-compose.yml` | Phải bỏ default trước khi deploy |
| 15 | `gold_top_skills` bị 1 công ty chi phối | `gold_top_skills.sql` | MBBANK đăng 42/196 IT jobs (21%). Logic ĐÚNG, vấn đề trình bày |

### Nợ MỚI từ sự cố RSC

| # | Vấn đề | File | Ảnh hưởng |
|---|---|---|---|
| 16 | **`--pages` không tồn tại** | `topdev.py` `main()` | Không argparse. Không test 1 page từ CLI mà không sửa code → cản trở chẩn đoán ĐÚNG LÚC cần nhất |
| 17 | **Checkpoint là dead code** | `topdev.py` | `main()` gọi `run(max_pages=30, resume=False)` hardcode. Airflow KHÔNG BAO GIỜ đọc checkpoint |
| 18 | ✅ **Retry không phân biệt loại lỗi** *(đã đo)* | `dags/` | `retries=3`, `retry_delay=5min`, **không `execution_timeout`**. Đo thật (`scheduled__2026-07-15T20:00`): 4 attempt × ~6s chạy + 3 × 5min chờ = **15m24s**. "18 phút" trên chart là **thời gian NẰM CHỜ**. Retry format-change 3 lần = tốn 15 phút đi đến cùng một kết luận. Vi phạm *"chỉ retry thứ có khả năng tự khỏi"* |
| 20 | **Quy tắc chọn `"jobs":[` dựa vào VỊ TRÍ** | `_extract_jobs_raw()` | Occurrence [1] (featured sidebar, 12 items) **cũng có `title`** — thứ duy nhất phân biệt với [0] (15 items) là **byte order**. TopDev đổi thứ tự render → lấy nhầm 12 job featured → **exit 0, task xanh, data sai**. Giảm nhẹ: có test M3 + log liệt kê mọi occurrence |
| 22 | **`_resolve` là dead code cho nhánh mới** | `topdev.py` | Format mới: mọi field `_normalise` đọc đều **inline**. Chỉ còn 2 ref `$21`/`$22` mà `_normalise` không đọc |
| 23 | **`_JOB_START` giòn với whitespace** | `topdev.py` | Regex expect `{"id":N,"title":` **không space**. Đổi serializer thêm 1 dấu cách → parser chết |
| 24 | 🔴 **Bronze KHÔNG phải raw** | `topdev.py`, `itviec.py`, `storage/postgres.py` | `upsert_bronze()` nhận dict **đã qua `_normalise`**. Cả 2 scraper nhất quán → **pattern có chủ đích**. Hậu quả: (1) mâu thuẫn notes/README ghi "giữ nguyên JSONB gốc"; (2) vi phạm *"Bronze phải trung thực với nguồn"*; (3) **không reparse được lịch sử**; (4) tên `raw_data` gây hiểu nhầm. **CHI PHÍ ĐÃ HIỆN THỰC HOÁ:** không xác định được cơ chế hỏng của `addresses` legacy. **2 hướng:** (a) ghi raw thật, dbt normalise ở Silver; (b) giữ nguyên nhưng **sửa cách mô tả** |
| 25 | 🔴 **Fixture SYNTHETIC chứng nhận cho code hỏng** | `tests/` | Test `addresses=[{"city":"Hà Nội"}]` **PASS xanh**, nhưng nhánh `isinstance(list)` **chưa bao giờ trả location ≠ "" trong production**. Nhánh `_extract_rsc_text` legacy thì KHÁC — chứng minh bởi **lịch sử production 2 tuần**. Hai nhánh legacy, hai chất lượng bằng chứng |
| 26 | **25 job "mồ côi"** | data | Chỉ tồn tại trong scrape trước 17/7, `location=""`, không gặp lại. Không backfill được: re-scrape không lấy lại (đã rơi khỏi page 1-30), reparse không được (#24). Sẽ **tự lộ ra** khi có `last_seen_at` (#7) |
| 27 | **Verify chỉ chạy 1 file test** | quy trình | Commit `de8e345`+`f7a29e6` với suite đang đỏ (**2 failed / 40 passed**, verify bằng `git worktree`). **Đo một tập con rồi báo như toàn bộ.** FIX: lệnh verify chuẩn ở mục 1 |
| 29 | 🔴 **`max_pages=30` → chỉ scrape ~9% job board** | `topdev.py` `main()` | 15 job/page × 30 pages = **450 job**, cố định. TopDev có ~334 page (số từ notes cũ, **cần verify**) → ~5,010 job → pipeline chỉ thấy **~9%**. Bảng bronze theo ngày xác nhận: Jul 15=450, Jul 16=451, Jul 17=461 — **chưa bao giờ khác**. Kết hợp #17 → **"backfill từ page 61" là FICTION**. **Ảnh hưởng CV/README:** số liệu là "30 page đầu", không phải toàn bộ TopDev |
| 31 | 🔴 **KHÔNG có alert khi task fail** *(mới)* | `dags/job_hunting_pipeline.py` | Không `on_failure_callback`, không `email_on_failure`. Telegram bot chỉ gửi digest job, **không gửi alert lỗi**. Hậu quả đo được: task đỏ 08:00 ngày 16, phát hiện ~03:00 ngày 17 = **~19 tiếng, ~6 DAG run fail liên tiếp**. So với itviec silent success (25 giờ) → **cải thiện gần như bằng không**. **Fail loud chỉ có giá trị nếu có người đang nghe.** FIX: `on_failure_callback` gửi Telegram — tái dùng `notifier/` sẵn có |
| 32 | **vietnamworks 1 row thiếu location** *(mới)* | data / `scraper/itviec.py` | 1/70 (1.4%). itviec 0/26 sạch hoàn toàn → không phải bug tầng silver. Hiện tượng riêng, chưa điều tra. Cheap query: `SELECT * FROM silver_jobs WHERE source='vietnamworks' AND coalesce(location,'')=''` |
| 33 | **`base.py` là dead code toàn phần** | `scraper/base.py` | `grep BaseScraper` ra đúng 1 dòng (chính dòng định nghĩa). `TopDevScraper` và `ITviecScraper` đều KHÔNG có ngoặc kế thừa → `_get()` (delay + retry + raise_for_status + encoding) chưa bao giờ chạy. Hệ quả: `topdev.py` và `itviec.py` mỗi cái tự implement lại retry/encoding riêng — trùng lặp 3 lần |
| 34 | **Tài liệu từng ghi NGƯỢC về fix encoding** | README, PROGRESS 3c cũ | Cả hai từng ghi fix nằm ở `BaseScraper._get()`. Fix thật ở `topdev.py:276`. Đã sửa trong bản này |
| 35 | **`test_base_get_forces_utf8` test dead code** | `tests/test_scraper_encoding.py` | Test phải tự nặn class con chỉ tồn tại trong file test (vì `ABC` cấm khởi tạo). Xoá `base.py:36` → test ĐỎ nhưng production không ảnh hưởng. 1/3 test encoding đang canh nhầm chỗ |

---

## 8. Câu hỏi mở

| # | Câu hỏi | Trạng thái |
|---|---|---|
| ~~A~~ | ~~25 row thiếu location: H_a hay H_b?~~ | ✅ **H_a.** 100% missing qua tất cả 5 ngày trước fix (950 rows). Bug toàn phần từ ngày đầu, không phải 25 job cá biệt |
| ~~B~~ | ~~Cửa sổ TopDev đổi format?~~ | ✅ **4h51m** — LAST SUCCESS 2026-07-16 03:08:22, FIRST FAIL 2026-07-16 08:00:01 UTC (= 10:08–15:00 giờ VN) |
| ~~C~~ | ~~Duration 18 phút là gì?~~ | ✅ **Thời gian NẰM CHỜ.** `retries=3`, `retry_delay=5min`, không `execution_timeout`. 4 attempt × 6s + 3 × 5min = 15m24s. Xác nhận #18 |
| **D** | TopDev thật sự có bao nhiêu page? | ⬜ Số "334" từ notes cũ, chưa verify. Cần cho #29 và cho câu chữ CV |

---

## 9. Đính chính — những gì tài liệu CŨ ghi SAI

| Ghi sai | Thực tế |
|---|---|
| **"MTTD ≈ 1 chu kỳ DAG"** | ❌ Đó là MTTD của **hệ thống**. MTTD của **con người** = **~19 tiếng** (task đỏ 08:00 ngày 16 → phát hiện ~03:00 ngày 17, ~6 run fail). Không có alert (#31). So với itviec silent success (25h) → cải thiện gần như bằng không |
| **"`""` làm `not_null` test PASS → bug tàng hình"** | ❌ **Không hề có test nào cho `location`** trong `schema.yml`. `""` không đánh bại test hiện tại — nó sẽ đánh bại **test tương lai**, tức bẫy đặt cho người đi sửa |
| **"Dashboard hiển thị 26 dòng trống 2 tuần"** | ❌ 26 là con số **SAU FIX**. Suốt 2 tuần, topdev = ~85% silver và 100% rỗng → dashboard trống **~461/539 dòng** |
| **"FIRST FAIL Jul 17 01:58"** | ❌ **Jul 16 08:00:01 UTC** (log thật). Timeline cũ sai ~18 tiếng — có thể do đọc `run_id` (logical date) thay vì timestamp thực thi |
| **"15 → 22 job/page, TopDev tăng page size"** | ❌ **BÁO ĐỘNG GIẢ.** Vẫn **15 job/page**. Con số 22 là artifact của probe regex ngu — đếm **gộp sidebar "featured jobs"** (12 items) vào danh sách chính (15 items) |
| "checkpoint = 60, còn ~274 pages cần backfill" | ❌ Checkpoint là **dead code** (`resume=False`). Backfill từ page 61 **chưa bao giờ chạy** (#17, #29) |
| Notes mục 2: "giữ nguyên JSONB gốc" | ❌ **SAI** (#24). Bronze là **landing zone JSONB pre-transform**, `_normalise` lossy chạy trước khi ghi |
| "silver là view over bronze" | ❌ `{{ config(materialized="table") }}` — là **table** (Quyết định 5) |
| "upsert override key cũ" | ❌ `ON CONFLICT (source, source_id, DATE(scraped_at AT TIME ZONE 'UTC')) **DO NOTHING**`. Job xuất hiện lại ngày mai → DATE khác → **INSERT row MỚI** (Quyết định 2) |
| "450/450 = 100% có location" | ❌ **Lỗi mẫu số** — hai population khác nhau. Mẫu số thật = 475 → **94.7%** |
| "25 row thiếu location vì `addresses` shape lạ" | ❌ Không phải 25 job cá biệt. 100% row trước 17/7 đều thiếu. Cơ chế hỏng **không xác định được** (#24) |
| "f7a29e6: 12/12 PASS" | ❌ `pytest tests/` = **2 failed / 40 passed**. Chỉ chạy 1 file (#27) |

---

## 10. Việc còn lại

### Ưu tiên cao
- [ ] **#31 — `on_failure_callback` gửi Telegram.** Rẻ nhất, ROI cao nhất. Không có nó thì mọi `sys.exit(1)` chỉ là hét vào khoảng không
- [ ] **Sửa notes phỏng vấn mục 2** — bỏ "giữ nguyên JSONB gốc" (#24). Chỗ **dễ mất điểm nhất** nếu người phỏng vấn mở repo
- [ ] **Sửa CV/README** — số mới (582 jobs / 222 IT / 134 companies) + mô tả đúng phạm vi "first 30 pages" (#29)
- [ ] **Commit PROGRESS.md này**
- [ ] **#32** — 1 query điều tra vietnamworks row thiếu location
- [ ] **Cụm #7 + #8 + #13 + #21** — session riêng, đầu ngân sách. Nhớ cảnh báo `ORDER BY` ở mục 7

### Còn lại
- [ ] Câu hỏi mở #D (TopDev bao nhiêu page)
- [ ] Tách "hết page" khỏi "parser hỏng" (`if not new_jobs:` gộp chung → parser hỏng thì `clear_checkpoint()` xoá trạng thái phục hồi đúng lúc cần nhất). *Giảm nhẹ: checkpoint đang dead code (#17)*
- [ ] Dọn #2, #3, #4
- [ ] `dbt docs generate` + serve
- [ ] Deploy Streamlit dashboard
- [ ] GitHub Actions CI (pytest + dbt build trên mỗi PR)

---

## 11. Bài học vận hành

- 🔴 **Fail loud chỉ có giá trị nếu có người đang nghe** — `sys.exit(1)` chạy đúng, task đỏ ngay chu kỳ đầu, và hét vào khoảng không 19 tiếng. **MTTD hệ thống ≠ MTTD con người**; cái thứ hai mới là cái đếm
- 🔴 **`""` không đánh bại test hiện tại — nó đánh bại test TƯƠNG LAI** — bẫy đặt sẵn cho chính người đi sửa. Và `not_null` là test sai; test đúng phải bắt "cột rỗng âm thầm gần như toàn bộ"
- 🔴 **Fixture synthetic có thể CHỨNG NHẬN cho code hỏng** — test `[{"city":"Hà Nội"}]` xanh, nhánh chưa bao giờ chạy được trong production
- **Đo trạng thái SAU FIX rồi kể như lịch sử** — "26 dòng trống" thay vì "85% dòng trống 2 tuần". Lặp lại nhiều lần
- **Test có thể chủ động bảo vệ bug** — 2 test assert "returns empty" đóng băng chính hành vi nuốt lỗi. **Test đỏ ≠ code sai**
- **Đo một tập con rồi báo như toàn bộ** — chạy 1 file test rồi báo "12/12 PASS" giấu 2 test đỏ qua 2 commit
- **Fixture không đủ đa dạng làm mutation vô nghĩa** — 1 occurrence → `first == last` → M3 thành no-op → gap ẩn trong bộ test xanh
- **"Compacted conversation" là mất mát thật** — context nén ngay trước bước viết test, yêu cầu mutation test biến mất, không ai báo lỗi. Thấy "Compacted" → nhắc lại ràng buộc
- **Probe rẻ hơn tranh luận** — nhiều giả định về format bị lật bởi probe chạy vài phút
- **Phép đo độc lập ≠ phép đo đúng** — regex ngu đếm gộp sidebar → "22 job/page" → suýt sửa nhầm `max_pages`. Nó chỉ có ích để **báo động khi hai phép đo lệch nhau**
- **Hai giả thuyết cùng cho ra một con số** — không có gì mâu thuẫn để báo động, rất dễ chọn một mà không nhận ra đang chọn (H_a vs H_b, cả hai ra 25)
- **Chữ "raw" bị dùng để nói "raw-ish" ở 2 chỗ** (`bronze_jobs.raw_data`, `topdev_rsc_raw.txt`) — thói quen đặt tên
- **Bug lớn nhất được tìm ra do TAI NẠN** — location rỗng 100% chỉ lộ ra vì đang điều tra chuyện khác. Không cơ chế nào chủ động phát hiện nó

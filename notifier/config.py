# Keywords to match against job title (case-insensitive, any match = included).
# Leave empty to receive ALL IT jobs (is_it_job = true).
MATCH_KEYWORDS: list[str] = [
    # English
    "data engineer",
    "data analyst",
    "etl",
    "analytics engineer",
    "data pipeline",
    "dataops",
    "data platform",
    "data infrastructure",
    "bi engineer",
    "database engineer",
    # Vietnamese equivalents — is_it_job macro is bilingual; MATCH_KEYWORDS must be too
    "kỹ sư dữ liệu",
    "kĩ sư dữ liệu",
    "phân tích dữ liệu",
    "khoa học dữ liệu",
    "kỹ sư phân tích",
    "chuyên viên dữ liệu",
]

# Optional level filter — only notify for these levels.
# Leave empty to receive all levels (including Senior, Lead, Manager...).
# Note: "Fresher" has its own level in silver_jobs (not merged into "Junior").
# Include "Unknown" to catch jobs where level couldn't be determined.
MATCH_LEVEL: list[str] = ["Junior", "Intern", "Fresher", "Unknown"]

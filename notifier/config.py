# Keywords to match against job title (case-insensitive, any match = included).
# Leave empty to receive ALL IT jobs (is_it_job = true).
MATCH_KEYWORDS: list[str] = [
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
]

# Optional level filter — only notify for these levels.
# Leave empty to receive all levels (including Senior, Lead, Manager...).
# Note: "Fresher" is normalized to "Junior" in silver_jobs — use "Junior" here.
# Include "Unknown" to catch jobs where level couldn't be determined.
MATCH_LEVEL: list[str] = ["Junior", "Intern", "Fresher", "Unknown"]

# Databricks notebook source
# MAGIC %md
# MAGIC # Preflight: AI functions on Free Edition
# MAGIC
# MAGIC Phase 0 check (see `docs/DESIGN.md`). Runs each AI function the design depends on,
# MAGIC records OK or FAIL with a short detail and shows a results table. A failing check does
# MAGIC not stop the others: failures are findings, copied into `docs/free-edition-checks.md`.
# MAGIC
# MAGIC Run interactively on serverless with "Run all". Empty widgets default to your `personal`
# MAGIC target (catalog `staffmatch_dev`, ml_schema `dev_<your user>_ml`, samples in its
# MAGIC `preflight` volume). Fill them in only to test another target. Nothing is written.
# MAGIC
# MAGIC The first cell installs the Python parsing fallback (`pypdf`, `python-docx`). If it fails,
# MAGIC serverless cannot reach PyPI: that is itself a finding.

# COMMAND ----------

# MAGIC %pip install --quiet pypdf python-docx

# COMMAND ----------

import json
import re
import time
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("ml_schema", "")
dbutils.widgets.text("samples_path", "")  # /Volumes/<catalog>/<ml schema>/preflight
dbutils.widgets.text("chat_endpoint", "databricks-meta-llama-3-3-70b-instruct")
dbutils.widgets.text("embedding_endpoint", "databricks-gte-large-en")

# Empty widgets fall back to the `personal` target's names, derived from the logged-in user
# the same way development mode builds its prefix (dev_<short name>_): a redeploy resets
# widget values, so a plain "Run all" should just work.
user = spark.sql("SELECT current_user() AS u").first()["u"]
short_name = re.sub(r"[^a-z0-9]", "_", user.split("@")[0].lower())

catalog = dbutils.widgets.get("catalog") or "staffmatch_dev"
ml_schema = dbutils.widgets.get("ml_schema") or f"dev_{short_name}_ml"
samples_path = dbutils.widgets.get("samples_path") or f"/Volumes/{catalog}/{ml_schema}/preflight"
chat_endpoint = dbutils.widgets.get("chat_endpoint")
embedding_endpoint = dbutils.widgets.get("embedding_endpoint")

# These values are pasted into SQL text, so accept only plain names and paths.
for name, value, pattern in [
    ("catalog", catalog, r"^[A-Za-z0-9_]+$"),
    ("ml_schema", ml_schema, r"^[A-Za-z0-9_]+$"),
    ("samples_path", samples_path, r"^/Volumes/[A-Za-z0-9_/]+$"),
    ("chat_endpoint", chat_endpoint, r"^[A-Za-z0-9_.-]+$"),
    ("embedding_endpoint", embedding_endpoint, r"^[A-Za-z0-9_.-]+$"),
]:
    if not re.match(pattern, value):
        raise ValueError(f"Parameter {name} is missing or invalid: {value!r}")

print(f"Catalog {catalog}, schema {ml_schema}, samples {samples_path}")
print(f"Chat {chat_endpoint}, embeddings {embedding_endpoint}")

# COMMAND ----------

# Small fixed CV text for the text-only functions. Fake contact details so ai_mask has work.
SAMPLE_TEXT = (
    "Alex Morgan, Senior Data Engineer at Meridian Consulting, London. "
    "Email: alex.morgan@example.com, phone: +44 20 7946 0958. "
    "8 years of experience. Skills: Python (expert), SQL (expert), Apache Spark (advanced), "
    "Databricks (advanced), dbt (intermediate). Databricks Certified Data Engineer Professional."
)

results = []


def check(name, fn):
    """Run one check. fn returns (ok: bool, detail: str). Exceptions count as FAIL."""
    start = time.time()
    try:
        ok, detail = fn()
        status = "OK" if ok else "FAIL"
    except Exception as e:  # the error message is the finding
        status, detail = "FAIL", f"{type(e).__name__}: {e}"
    seconds = round(time.time() - start, 1)
    results.append((name, status, str(detail)[:1000], seconds))
    print(f"{status:4}  {name}  ({seconds}s)  {str(detail)[:200]}")


def sql_str(s):
    """Quote a Python string as a SQL string literal."""
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `ai_query` with a chat and an embedding endpoint

# COMMAND ----------

def chat():
    r = spark.sql(
        f"SELECT ai_query('{chat_endpoint}', 'Reply with the single word OK.') AS r"
    ).first()["r"]
    return bool(r), f"{chat_endpoint}: {r!r}"


def embedding():
    dims = spark.sql(
        f"SELECT size(ai_query('{embedding_endpoint}', 'hello')) AS d"
    ).first()["d"]
    return bool(dims and dims > 0), f"{embedding_endpoint}: {dims} dimensions"


check("ai_query_chat", chat)
check("ai_query_embedding", embedding)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `ai_parse_document` on the sample PDF and DOCX

# COMMAND ----------

_parsed = None


def parse_all():
    """Parse every file in the samples volume once; both checks reuse the result.
    If the query fails, the exception reaches check() and is recorded as FAIL."""
    global _parsed
    if _parsed is None:
        _parsed = spark.sql(f"""
            SELECT
              path,
              parsed:error_status::string AS error_status,
              size(try_cast(parsed:document:elements AS ARRAY<VARIANT>)) AS n_elements,
              substr(parsed:document:elements[0]:content::string, 1, 80) AS first_text
            FROM (
              SELECT path, ai_parse_document(content) AS parsed
              FROM read_files('{samples_path}', format => 'binaryFile')
            )
        """).collect()
    return _parsed


def parse_for(ext):
    def fn():
        rows = [r for r in parse_all() if r["path"].lower().endswith(ext)]
        if not rows:
            return False, f"no {ext} file in {samples_path}"
        r = rows[0]
        ok = r["error_status"] is None and (r["n_elements"] or 0) > 0
        return ok, (
            f"{r['path'].split('/')[-1]}: elements={r['n_elements']}, "
            f"error={r['error_status']}, first={r['first_text']!r}"
        )
    return fn


check("ai_parse_document_pdf", parse_for(".pdf"))
check("ai_parse_document_docx", parse_for(".docx"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `ai_extract`, `ai_classify`, `ai_mask`

# COMMAND ----------

def extract():
    r = spark.sql(
        f"SELECT to_json(ai_extract({sql_str(SAMPLE_TEXT)}, "
        "array('person', 'email', 'job title'))) AS r"
    ).first()["r"]
    return bool(r) and "Alex" in r, r


def classify():
    r = spark.sql(
        f"SELECT ai_classify({sql_str(SAMPLE_TEXT)}, "
        "array('junior', 'mid-level', 'senior')) AS r"
    ).first()["r"]
    return bool(r), f"seniority: {r!r}"


def mask():
    r = spark.sql(
        f"SELECT ai_mask({sql_str(SAMPLE_TEXT)}, array('email', 'phone')) AS r"
    ).first()["r"]
    hidden = "alex.morgan@example.com" not in r and "7946" not in r
    return hidden, r[:200]


check("ai_extract", extract)
check("ai_classify", classify)
check("ai_mask", mask)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Parsing fallback in Python (`pypdf`, `python-docx`)
# MAGIC
# MAGIC Replaces `ai_parse_document`, which is blocked on this workspace since November 2026.
# MAGIC Volumes are readable as local paths on serverless.

# COMMAND ----------

import os


def python_parse(ext):
    def fn():
        files = [f for f in os.listdir(samples_path) if f.lower().endswith(ext)]
        if not files:
            return False, f"no {ext} file in {samples_path}"
        path = os.path.join(samples_path, files[0])
        if ext == ".pdf":
            from pypdf import PdfReader
            text = "\n".join(page.extract_text() or "" for page in PdfReader(path).pages)
        else:
            import docx
            text = "\n".join(p.text for p in docx.Document(path).paragraphs)
        found = "Alex Morgan" in text
        return found, f"{files[0]}: {len(text)} chars, starts {text[:60]!r}"
    return fn


check("python_parse_pdf", python_parse(".pdf"))
check("python_parse_docx", python_parse(".docx"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Results

# COMMAND ----------

run_ts = datetime.now(timezone.utc)
df = spark.createDataFrame(
    [(run_ts, name, status, detail, seconds) for name, status, detail, seconds in results],
    "run_ts TIMESTAMP, check STRING, status STRING, detail STRING, seconds DOUBLE",
)
display(df)

failed = [name for name, status, _, _ in results if status != "OK"]
summary = {"ok": len(results) - len(failed), "failed": failed}
print(summary)
dbutils.notebook.exit(json.dumps(summary))

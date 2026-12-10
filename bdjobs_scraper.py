import json
import logging
import re
import time
from contextlib import contextmanager
from datetime import datetime
from queue import Empty, Queue
from threading import Lock, Thread

import pandas as pd
import psycopg2
from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.common.exceptions import TimeoutException
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.common.action_chains import ActionChains
from webdriver_manager.chrome import ChromeDriverManager


# ============================================================================
# CONFIGURATION
# ============================================================================

DB_CONFIG = {
    "host": "localhost",
    "port": "5432",
    "dbname": "postgres",
    "user": "postgres",
    "password": "1234",
}

NUM_WORKERS = 3
BASE_URL = "https://bdjobs.com/h/jobs"
TOTAL_PAGES = 40
TEST_JOB_LIMIT = 2
MAX_RETRIES = 2
DELAY_BETWEEN_PAGES = 2
DELAY_BETWEEN_JOBS = 1.5
PAGE_LOAD_TIMEOUT = 35
DETAIL_WAIT_SECONDS = 18
LIST_LOAD_RETRIES = 3
DETAIL_SECTION_RETRIES = 3
BACKUP_FILE = "bdjobs_scraped_backup.jsonl"
backup_lock = Lock()


# ============================================================================
# LOGGING SETUP
# ============================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [%(levelname)s] - [%(threadName)-10s] - %(message)s",
)
logger = logging.getLogger(__name__)


# ============================================================================
# SHARED CHROME DRIVER PATH
# ============================================================================

CHROME_DRIVER_PATH = None


def get_chrome_driver_path():
    global CHROME_DRIVER_PATH
    if CHROME_DRIVER_PATH is None:
        CHROME_DRIVER_PATH = ChromeDriverManager().install()
    return CHROME_DRIVER_PATH


def make_chrome_driver():
    options = Options()
    options.add_argument("--headless=new")
    options.add_argument(
        "--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
    )
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument("--no-sandbox")
    options.add_argument("--window-size=1920,1080")
    options.page_load_strategy = "eager"

    driver = webdriver.Chrome(
        service=Service(get_chrome_driver_path()),
        options=options,
    )
    driver.set_page_load_timeout(PAGE_LOAD_TIMEOUT)
    return driver


# ============================================================================
# STATISTICS CLASS
# ============================================================================

class ScraperStats:
    def __init__(self):
        self.lock = Lock()
        self.total_pages = 0
        self.total_jobs_found = 0
        self.existing_jobs = 0
        self.new_jobs_found = 0
        self.jobs_scraped = 0
        self.jobs_saved = 0
        self.jobs_skipped_existing = 0
        self.jobs_failed = 0
        self.start_time = datetime.now()

    def update_pages(self, count):
        with self.lock:
            self.total_pages = count

    def increment_jobs_found(self):
        with self.lock:
            self.total_jobs_found += 1

    def set_existing_jobs(self, count):
        with self.lock:
            self.existing_jobs = count

    def increment_new_jobs(self):
        with self.lock:
            self.new_jobs_found += 1

    def increment_scraped(self):
        with self.lock:
            self.jobs_scraped += 1

    def increment_saved(self):
        with self.lock:
            self.jobs_saved += 1

    def increment_skipped_existing(self):
        with self.lock:
            self.jobs_skipped_existing += 1

    def increment_failed(self):
        with self.lock:
            self.jobs_failed += 1

    def print_summary(self, test_mode=False):
        with self.lock:
            elapsed = (datetime.now() - self.start_time).total_seconds()
            mode = "TEST MODE" if test_mode else "FULL MODE"
            print("\n" + "=" * 80)
            print(f"SCRAPING SUMMARY ({mode})")
            print("=" * 80)
            print(f"Total Pages Scraped:     {self.total_pages}")
            print(f"Total Job Links Found:   {self.total_jobs_found}")
            print(f"Existing Jobs in DB:     {self.existing_jobs}")
            print(f"New Jobs Found:          {self.new_jobs_found}")
            print(f"Existing Jobs Skipped:   {self.jobs_skipped_existing}")
            print(f"Jobs Successfully Saved: {self.jobs_saved}")
            print(f"Jobs Failed:             {self.jobs_failed}")
            print(f"Total Time:              {elapsed:.2f} seconds")
            if self.jobs_scraped > 0:
                print(f"Average Time/Job:        {elapsed / self.jobs_scraped:.2f} seconds")
            print("=" * 80 + "\n")


stats = ScraperStats()


# ============================================================================
# DATABASE MANAGER
# ============================================================================

class DatabaseManager:
    def __init__(self, config):
        self.config = config

    @contextmanager
    def connection(self):
        conn = None
        try:
            conn = psycopg2.connect(
                host=self.config["host"],
                port=self.config["port"],
                database=self.config["dbname"],
                user=self.config["user"],
                password=self.config["password"],
            )
        except psycopg2.Error as e:
            logger.error(f"Database connection error: {e}")
            yield None
            return

        try:
            yield conn
        except psycopg2.Error as e:
            if conn:
                conn.rollback()
            logger.error(f"Database error: {e}")
            raise
        finally:
            if conn:
                conn.close()

    def test_connection(self):
        with self.connection() as conn:
            return conn is not None

    def ensure_schema(self):
        """Idempotently ensure newer columns (e.g. salary, industry,
        employee_size) exist so inserts never fail against an older table
        definition. Safe to call every run."""
        with self.connection() as conn:
            if not conn:
                logger.error("Could not connect to database to verify schema")
                return False
            with conn.cursor() as cursor:
                cursor.execute("ALTER TABLE bdjobs ADD COLUMN IF NOT EXISTS salary TEXT")
                cursor.execute("ALTER TABLE bdjobs ADD COLUMN IF NOT EXISTS industry TEXT")
                cursor.execute("ALTER TABLE bdjobs ADD COLUMN IF NOT EXISTS employee_size TEXT")
            conn.commit()
        logger.info("Schema check complete (salary, industry, employee_size columns present)")
        return True

    def get_existing_job_ids(self):
        with self.connection() as conn:
            if not conn:
                logger.error("Could not connect to database")
                return set()
            with conn.cursor() as cursor:
                cursor.execute("SELECT job_id FROM bdjobs")
                job_ids = set(str(row[0]) for row in cursor.fetchall())
        logger.info(f"Found {len(job_ids)} existing jobs in database")
        stats.set_existing_jobs(len(job_ids))
        return job_ids

    def insert_job_realtime(self, job_data):
        try:
            with self.connection() as conn:
                if not conn:
                    logger.error(f"Cannot insert job {job_data.get('job_id')} - DB connection failed")
                    stats.increment_failed()
                    return False

                insert_query = """
                    INSERT INTO bdjobs
                    (created_date, company_name, job_url, job_id, job_title,
                     application_deadline, published_date, vacancy, salary,
                     job_location, address, experience, requirement,
                     industry, employee_size)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (job_id) DO NOTHING
                """
                with conn.cursor() as cursor:
                    cursor.execute(insert_query, (
                        job_data.get("created_date"),
                        job_data.get("company_name"),
                        job_data.get("job_url"),
                        job_data.get("job_id"),
                        job_data.get("job_title"),
                        normalize_db_date(job_data.get("application_deadline")),
                        normalize_db_date(job_data.get("published_date")),
                        job_data.get("vacancy"),
                        job_data.get("salary"),
                        job_data.get("job_location"),
                        job_data.get("address"),
                        job_data.get("experience"),
                        job_data.get("requirement"),
                        job_data.get("industry"),
                        job_data.get("employee_size"),
                    ))
                    inserted = cursor.rowcount > 0
                conn.commit()

            if inserted:
                logger.info(f"Saved: ID={job_data.get('job_id')} | {job_data.get('company_name')}")
                stats.increment_saved()
            else:
                logger.info(f"Skipped existing during insert: ID={job_data.get('job_id')}")
                stats.increment_skipped_existing()

            return inserted
        except Exception as e:
            logger.error(f"Error saving job {job_data.get('job_id')}: {e}")
            stats.increment_failed()
            return False


# ============================================================================
# TEXT HELPERS
# ============================================================================

SECTION_BOUNDARIES = [
    "requirements",
    "education",
    "experience",
    "additional requirements",
    "responsibilities & context",
    "responsibilities",
    "skills & expertise",
    "compensation & other benefits",
    "employment status",
    "job location",
    "company information",
]


def normalize_db_date(value):
    """Convert scraped date strings to YYYY-MM-DD or None for SQL DATE columns."""
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.upper() == "N/A":
        return None
    text = re.sub(
        r"^(?:application\s+deadline|published)\s*:?\s*",
        "",
        text,
        flags=re.IGNORECASE,
    ).strip()
    for fmt in (
        "%Y-%m-%d",
        "%d %b %Y",
        "%d %B %Y",
        "%b %d, %Y",
        "%B %d, %Y",
        "%d-%m-%Y",
        "%d/%m/%Y",
    ):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    match = re.search(r"\b(\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4})\b", text)
    if match:
        for fmt in ("%d %b %Y", "%d %B %Y"):
            try:
                return datetime.strptime(match.group(1), fmt).strftime("%Y-%m-%d")
            except ValueError:
                continue
    return None


def clean_text(text):
    return re.sub(r"\s+", " ", text or "").strip()


def normalize_line(line):
    line = clean_text(line)
    line = line.replace("\ufffd", "-")
    line = re.sub(r"^[\u2022\-\u2013*]\s*", "", line)
    return line.strip()


def dedupe_keep_order(items):
    seen = set()
    output = []
    for item in items:
        item = normalize_line(item)
        key = item.lower()
        if item and key not in seen:
            seen.add(key)
            output.append(item)
    return output


def body_lines(soup=None, text=None):
    raw_text = text
    if raw_text is None:
        body = soup.body or soup
        raw_text = body.get_text("\n")
    lines = [normalize_line(line) for line in raw_text.splitlines()]
    return [line for line in lines if line]


def find_line_index(lines, names, start=0):
    wanted = {name.lower() for name in names}
    for idx in range(start, len(lines)):
        if lines[idx].lower() in wanted:
            return idx
    return -1


def collect_between(lines, start_names, stop_names, search_start=0):
    start_idx = find_line_index(lines, start_names, search_start)
    if start_idx == -1:
        return []
    stop_set = {name.lower() for name in stop_names}
    collected = []
    for line in lines[start_idx + 1:]:
        if line.lower() in stop_set:
            break
        collected.append(line)
    return dedupe_keep_order(collected)


def format_section(title, items):
    items = dedupe_keep_order(items)
    if not items:
        return ""
    return f"{title}: " + " | ".join(items)


def append_job_backup(job_data):
    with backup_lock:
        with open(BACKUP_FILE, "a", encoding="utf-8") as backup_file:
            backup_file.write(json.dumps(job_data, ensure_ascii=False) + "\n")


def extract_list_after_label_row(soup, label_name):
    rows = soup.find_all(
        "div",
        class_=lambda x: x and "text-[#333]" in str(x) and "flex" in str(x) and "gap-1" in str(x),
    )
    for row in rows:
        label = row.find("span")
        if not label:
            continue
        if label_name.lower() not in clean_text(label.get_text()).lower():
            continue
        content_div = row.find(
            "div",
            class_=lambda x: x and "leading-6" in str(x) and "font-semibold" in str(x),
        )
        if not content_div:
            continue
        items = [li.get_text(" ", strip=True) for li in content_div.find_all("li")]
        if items:
            return dedupe_keep_order(items)
        text = clean_text(content_div.get_text(" "))
        return [text] if text else []
    return []


def collect_best_between(lines, start_names, stop_names, search_start=0):
    wanted = {name.lower() for name in start_names}
    stop_set = {name.lower() for name in stop_names}
    best_items = []
    best_score = -1

    for idx in range(search_start, len(lines)):
        if lines[idx].lower() not in wanted:
            continue
        collected = []
        for line in lines[idx + 1:]:
            lower = line.lower()
            if lower in stop_set:
                break
            if lower not in wanted:
                collected.append(line)
        items = dedupe_keep_order(collected)
        if not items:
            continue
        score = sum(len(item) for item in items) + (len(items) * 25)
        if score > best_score:
            best_score = score
            best_items = items

    return best_items


def extract_skills_from_lines(lines):
    return collect_best_between(
        lines,
        ["Skills & Expertise"],
        [
            "salary & benefits",
            "compensation & other benefits",
            "employment status",
            "job location",
            "company information",
        ],
    )


REQUIREMENT_HEADINGS = {
    "requirements",
    "education",
    "experience",
    "additional requirements",
    "responsibilities & context",
    "responsibilities",
    "skills & expertise",
    "compensation & other benefits",
    "employment status",
    "job location",
}

REQUIREMENT_STOP_HEADINGS = {
    "company information",
    "job highlights",
    "read before apply",
    "apply procedure",
    "email your cv",
    "hard copy",
    "job source",
    "report this job",
}


def title_for_requirement_heading(line):
    return " ".join(word.capitalize() if word != "&" else word for word in line.split())


def extract_requirement_block_from_lines(lines):
    start_candidates = []
    for idx, line in enumerate(lines):
        lower = line.lower()
        if lower == "requirements":
            start_candidates.append(idx)

    if not start_candidates:
        for idx, line in enumerate(lines):
            if line.lower() in {"education", "responsibilities & context", "skills & expertise"}:
                start_candidates.append(idx)

    best_block = []
    best_score = -1

    for start_idx in start_candidates:
        block = []
        for line in lines[start_idx:]:
            lower = line.lower()
            if lower in REQUIREMENT_STOP_HEADINGS:
                break
            block.append(line)

        score = sum(len(item) for item in block) + len(block) * 20
        non_heading_items = [
            item for item in block
            if item.lower() not in REQUIREMENT_HEADINGS
            and item.lower() not in {"suggested by", "bdjobs", "salary & benefits"}
        ]
        has_real_content = any(
            marker in " ".join(block).lower()
            for marker in [
                "bachelor", "master", "business area", "salary review",
                "festival bonus", "mobile bill", "age ", "develop ",
                "maintain ", "coordinate ", "negotiation",
            ]
        ) or len(non_heading_items) >= 5

        if has_real_content and score > best_score:
            best_score = score
            best_block = block

    if not best_block:
        return "N/A"

    output = []
    previous_was_heading = False

    for line in dedupe_keep_order(best_block):
        lower = line.lower()
        if lower in {"suggested by", "bdjobs"}:
            continue
        if lower in REQUIREMENT_HEADINGS:
            if output and output[-1] != "":
                output.append("")
            output.append(f"{title_for_requirement_heading(line)}:")
            previous_was_heading = True
            continue
        if previous_was_heading:
            output.append(f"- {line}")
        else:
            output.append(f"- {line}")
        previous_was_heading = False

    return "\n".join(output).strip() or "N/A"


def extract_experience_and_requirement(soup, visible_text=None):
    lines = body_lines(text=visible_text) if visible_text else body_lines(soup)
    experience_items = extract_list_after_label_row(soup, "Experience")
    if not experience_items:
        experience_items = collect_best_between(
            lines,
            ["Experience"],
            [
                "additional requirements",
                "responsibilities & context",
                "responsibilities",
                "skills & expertise",
                "compensation & other benefits",
                "employment status",
            ],
        )
    experience = " | ".join(dedupe_keep_order(experience_items)) if experience_items else "N/A"
    requirement = extract_requirement_block_from_lines(lines)
    return experience, requirement if requirement else "N/A"


def extract_summary_field(soup, label_name):
    """Extract a labeled value from the <app-summary> card (new layout).

    Each item renders as:
      <p><span>Label:</span><span title="VALUE">VALUE</span></p>
    """
    container = soup.find("app-summary") or soup
    target = label_name.strip().rstrip(":").lower()
    for p in container.find_all("p"):
        spans = p.find_all("span", recursive=False)
        if len(spans) < 2:
            continue
        label = clean_text(spans[0].get_text()).rstrip(":").lower()
        if label != target:
            continue
        value = clean_text(spans[1].get("title") or spans[1].get_text())
        if value:
            return value
    return None


def extract_application_deadline(soup, lines):
    """Extract application deadline from new or legacy bdjobs detail DOM."""
    for p in soup.find_all("p"):
        text = clean_text(p.get_text())
        if not text.lower().startswith("application deadline"):
            continue
        spans = p.find_all("span", recursive=False)
        if len(spans) >= 2:
            val = clean_text(spans[1].get_text())
            if val:
                return val
        match = re.search(r"application\s+deadline\s*:\s*(.+)", text, re.IGNORECASE)
        if match:
            val = clean_text(match.group(1))
            if val:
                return val

    deadline_tag = soup.find("p", class_="text-xs sm:text-sm font-semibold text-[#B32D7D]")
    if deadline_tag:
        val = clean_text(deadline_tag.get_text())
        if val:
            return val

    idx = find_line_index(lines, ["Application Deadline :"])
    if idx != -1 and idx + 1 < len(lines):
        return lines[idx + 1]

    for line in lines:
        match = re.match(r"application\s+deadline\s*:\s*(.+)", line, re.IGNORECASE)
        if match:
            val = clean_text(match.group(1))
            if val:
                return val

    return "N/A"


def extract_salary_from_soup(soup):
    """Salary rows use: <div class="text-[#333] flex gap-1 ...">
    <span>Salary:</span><span class="font-semibold">VALUE</span></div>
    - value is a plain sibling <span>, not wrapped in a content div like
    Experience/Vacancy, so extract_list_after_label_row() doesn't match it.
    """
    rows = soup.find_all(
        "div",
        class_=lambda x: x and "text-[#333]" in str(x) and "flex" in str(x) and "gap-1" in str(x),
    )
    for row in rows:
        spans = row.find_all("span", recursive=False)
        if len(spans) < 2:
            continue
        label = clean_text(spans[0].get_text()).rstrip(":").lower()
        if label != "salary":
            continue
        value = clean_text(spans[1].get_text())
        if value:
            return value
    return None


def extract_salary(soup, visible_text=None):
    # Primary: new <app-summary> label/value span pair
    salary = extract_summary_field(soup, "Salary")
    if salary:
        return salary

    # Legacy DOM match on the label/value span pair
    salary = extract_salary_from_soup(soup)
    if salary:
        return salary

    # Fallback: text-line search, same "Label:" -> next line pattern already
    # used elsewhere in this file for Vacancy:/Published:
    lines = body_lines(text=visible_text) if visible_text else body_lines(soup)
    idx = find_line_index(lines, ["Salary:"])
    if idx != -1 and idx + 1 < len(lines):
        value = lines[idx + 1]
        if value:
            return value

    return "N/A"


# ============================================================================
# NEW FIELD EXTRACTORS — Industry & Employee Size
# ============================================================================

def extract_industry(soup):
    """Extract industry badge(s) from the company information section.

    On bdjobs detail pages the industry appears as one or more pill-shaped
    badge spans, e.g.:
        <span class="hidden sm:inline-flex px-2 bg-[#F9FAFB] text-[12px]
              font-medium rounded-full h-[22px] border border-[#E4E7EC]
              text-[#344054] whitespace-nowrap ng-star-inserted">
            Garments/ Textile
        </span>

    Key distinguishing classes: rounded-full + bg-[#F9FAFB] + text-[#344054].
    Multiple badges are joined with " | ".
    """
    badges = soup.find_all(
        "span",
        class_=lambda x: (
            x
            and "rounded-full" in str(x)
            and "bg-[#F9FAFB]" in str(x)
            and "text-[#344054]" in str(x)
        ),
    )
    industries = []
    for badge in badges:
        text = clean_text(badge.get_text())
        if text:
            industries.append(text)
    # Deduplicate while preserving order
    seen = set()
    unique = []
    for item in industries:
        key = item.lower()
        if key not in seen:
            seen.add(key)
            unique.append(item)
    return " | ".join(unique) if unique else "N/A"


def extract_employee_size(soup):
    """Extract employee-size range from the company information section.

    The markup looks like:
        <span class="hidden sm:inline text-[#475467] text-xs sm:text-sm
              whitespace-nowrap ng-star-inserted">
            <span class="font-semibold text-[#475467]"> 501-1000 </span>
            Employees
        </span>

    Strategy: find outer <span> elements whose text contains the word
    "Employees", then read the font-semibold inner <span> for the value.
    """
    candidates = soup.find_all(
        "span",
        class_=lambda x: (
            x
            and "text-[#475467]" in str(x)
            and "whitespace-nowrap" in str(x)
        ),
    )
    for span in candidates:
        full_text = span.get_text()
        if "Employees" not in full_text and "employees" not in full_text:
            continue
        inner = span.find(
            "span",
            class_=lambda x: x and "font-semibold" in str(x),
        )
        if inner:
            value = clean_text(inner.get_text())
            if value:
                return value
    return "N/A"


# ============================================================================
# SCRAPING FUNCTIONS - FIXED PAGINATION (YOUR ORIGINAL WORKING CODE)
# ============================================================================

def extract_job_id_from_url(url):
    match = re.search(r"/details/(\d+)", url)
    return match.group(1) if match else None


def extract_company_and_job_title(soup):
    """
    bdjobs detail pages contain multiple <h2> tags: the real job title,
    the real company name, and (further down the page) more <h2> tags
    from a "similar jobs" / suggestions section that reuse the SAME
    styling as the real title. Picking h2_tags[0] / h2_tags[-1] by
    position is unreliable and was causing company_name and job_title
    to both end up as the company name.

    Instead, distinguish by class:
      - Job title h2:    class contains "text-[#2F64A3]"
      - Company name h2: class contains "text-[#333]" and "hover:underline"

    soup.find() returns the first match in document order, which is the
    real title/company at the top of the page (before any suggested-jobs
    section further down).
    """
    company_name = "N/A"
    job_title = "N/A"

    title_tag = soup.find(
        "h2",
        class_=lambda x: x and "text-[#101828]" in str(x) and "font-semibold" in str(x),
    ) or soup.find(
        "h2",
        class_=lambda x: x and "text-[#2F64A3]" in str(x),
    )
    if title_tag:
        job_title = clean_text(title_tag.get_text())

    company_tag = soup.find(
        "h2",
        class_=lambda x: x and "text-[#0E6596]" in str(x) and "hover:underline" in str(x),
    ) or soup.find(
        "h2",
        class_=lambda x: x and "text-[#333]" in str(x) and "hover:underline" in str(x),
    )
    if company_tag:
        company_name = clean_text(company_tag.get_text())
    else:
        article = soup.find("article")
        if article:
            article_h2 = article.find("h2", attrs={"title": True})
            if article_h2:
                company_name = clean_text(article_h2.get("title") or article_h2.get_text())

    return company_name, job_title


def load_detail_text(driver):
    visible_text = ""
    for attempt in range(DETAIL_SECTION_RETRIES):
        for _ in range(2):
            height = driver.execute_script("return document.body ? document.body.scrollHeight : 0")
            for y in range(0, max(height, 1), 700):
                driver.execute_script("window.scrollTo(0, arguments[0]);", y)
                time.sleep(0.25)
            time.sleep(0.75)

        visible_text = driver.execute_script("return document.body ? document.body.innerText : ''")
        lines = body_lines(text=visible_text)

        if extract_requirement_block_from_lines(lines) != "N/A":
            break

        if attempt + 1 < DETAIL_SECTION_RETRIES:
            logger.warning("Detail sections not fully loaded; refreshing detail page and retrying...")
            driver.refresh()
            time.sleep(2)

    driver.execute_script("window.scrollTo(0, 0);")
    return visible_text


def click_next_button(driver, page):
    """
    Original working pagination code from your test
    """
    try:
        # Scroll to bottom so Next button is visible
        driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
        time.sleep(1)

        # Find Next button and scroll into view
        next_btn = driver.find_element(By.XPATH, "//button[@aria-label='Next']")
        driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", next_btn)
        time.sleep(1)

        # Real mouse click via ActionChains
        ActionChains(driver).move_to_element(next_btn).click().perform()
        logger.info(f"Clicked Next button on page {page}")

        # Wait for page to change
        time.sleep(3)

        # Verify page changed by checking first link
        for attempt in range(15):
            time.sleep(1)
            new_anchors = driver.find_elements(By.CSS_SELECTOR, "a[href*='/details/']")
            if new_anchors:
                logger.info(f"Page {page} -> {page + 1} navigation successful")
                return True

        return True

    except Exception as e:
        logger.error(f"Error clicking Next button on page {page}: {e}")
        return False


def scrape_list_pages(total_pages=TOTAL_PAGES, test_mode=False):
    job_urls = []
    pages_scraped = 0
    logger.info(f"Starting to scrape {total_pages} pages from {BASE_URL}")

    driver = None
    try:
        driver = make_chrome_driver()

        logger.info("Loading job listing page...")
        driver.get(BASE_URL)
        time.sleep(5)

        WebDriverWait(driver, DETAIL_WAIT_SECONDS).until(
            EC.presence_of_element_located((By.CSS_SELECTOR, "a[href*='/details/']"))
        )

        for page in range(1, total_pages + 1):
            if test_mode and page > 1:
                break

            try:
                logger.info(f"Scraping page {page}/{total_pages}...")

                # Get all job links from current page
                job_links = []
                for attempt in range(LIST_LOAD_RETRIES):
                    if attempt > 0:
                        time.sleep(DELAY_BETWEEN_PAGES + attempt)

                    soup = BeautifulSoup(driver.page_source, "html.parser")
                    all_links = soup.find_all("a", href=True)
                    job_links = [
                        link for link in all_links
                        if "/details/" in link.get("href", "")
                    ]

                    # Fallback: regex scan
                    if not job_links:
                        detail_urls = re.findall(
                            r"(?:https?://(?:www\.)?bdjobs\.com)?/(?:h/)?details/\d+(?:\?[^\"'\s<>]*)?",
                            driver.page_source.replace("\\/", "/"),
                        )
                        job_links = [{"href": url} for url in detail_urls]

                    if job_links:
                        break

                    logger.warning(f"No job links on page {page}, attempt {attempt + 1}")

                seen_on_page = set()
                page_count = 0

                for card in job_links:
                    href = card.get("href", "") if hasattr(card, "get") else card.get("href", "")
                    if href in seen_on_page:
                        continue
                    seen_on_page.add(href)

                    if not href.startswith("http"):
                        href = "https://bdjobs.com" + href

                    if href not in job_urls:
                        job_urls.append(href)
                        stats.increment_jobs_found()
                        page_count += 1

                    if test_mode and len(job_urls) >= TEST_JOB_LIMIT:
                        break

                pages_scraped += 1
                logger.info(f"Page {page}: Found {page_count} new links (Total: {len(job_urls)})")

                if test_mode and len(job_urls) >= TEST_JOB_LIMIT:
                    break

                if page >= total_pages:
                    break

                # ✅ USE ORIGINAL WORKING CLICK FUNCTION
                if not click_next_button(driver, page):
                    logger.info("Pagination ended. Stopping.")
                    break

            except Exception as e:
                logger.error(f"Error scraping page {page}: {e}")

    except Exception as e:
        logger.error(f"Selenium error while scraping list pages: {e}")
    finally:
        if driver:
            driver.quit()

    stats.update_pages(pages_scraped)
    return job_urls


def scrape_job_details_with_driver(driver, job_url):
    driver.get(job_url)

    try:
        WebDriverWait(driver, DETAIL_WAIT_SECONDS).until(
            lambda d: "Application Deadline" in d.page_source
            and (
                len(d.find_elements(By.TAG_NAME, "app-summary")) > 0
                or len(d.find_elements(By.TAG_NAME, "h2")) >= 2
            )
        )
    except TimeoutException:
        logger.warning(f"Detail page wait timed out, parsing whatever loaded: {job_url}")

    visible_text = load_detail_text(driver)
    soup = BeautifulSoup(driver.page_source, "html.parser")
    lines = body_lines(text=visible_text)

    job_id = extract_job_id_from_url(job_url)

    company_name, job_title = extract_company_and_job_title(soup)

    application_deadline = extract_application_deadline(soup, lines)

    published_date = extract_summary_field(soup, "Published") or "N/A"
    if published_date == "N/A":
        published_idx = find_line_index(lines, ["Published:"])
        if published_idx != -1 and published_idx + 1 < len(lines):
            published_date = lines[published_idx + 1]
        else:
            for span in soup.find_all("span", class_="font-semibold"):
                text = clean_text(span.get_text())
                if re.search(r"\b\d{1,2}\s+[A-Z][a-z]{2}\s+\d{4}\b", text):
                    published_date = text
                    break

    vacancy = extract_summary_field(soup, "Vacancy") or "N/A"
    if vacancy == "N/A":
        vacancy_idx = find_line_index(lines, ["Vacancy:"])
        if vacancy_idx != -1 and vacancy_idx + 1 < len(lines):
            vacancy = lines[vacancy_idx + 1]
        else:
            for span in soup.find_all("span", class_="font-semibold"):
                text = clean_text(span.get_text())
                if text.isdigit() and len(text) <= 3:
                    vacancy = text
                    break

    job_location = extract_summary_field(soup, "Location") or "N/A"
    if job_location == "N/A":
        loc_section = soup.find("div", id="jobLocationSection")
        if loc_section:
            loc_ps = loc_section.find_all("p")
            if len(loc_ps) >= 2:
                job_location = clean_text(loc_ps[1].get_text()) or "N/A"
    if job_location == "N/A":
        location_tag = soup.find("span", class_="font-semibold break-words group relative")
        job_location = location_tag.get_text(strip=True) if location_tag else "N/A"
    if job_location == "N/A":
        location_idx = find_line_index(lines, ["Location:", "Job Location"])
        if location_idx != -1 and location_idx + 1 < len(lines):
            job_location = lines[location_idx + 1]

    address = "N/A"
    address_label = soup.find(
        lambda tag: tag.name in ["p", "span", "div"]
        and clean_text(tag.get_text()) == "Address:"
    )
    if address_label:
        address_p = address_label.find_next("p")
        if address_p:
            address = address_p.get_text("\n", strip=True)

    experience, requirement = extract_experience_and_requirement(soup, visible_text)
    salary = extract_salary(soup, visible_text)
    industry = extract_industry(soup)
    employee_size = extract_employee_size(soup)

    if company_name == "N/A" and job_title == "N/A" and experience == "N/A" and requirement == "N/A":
        raise ValueError("Page loaded without expected job details")

    job_data = {
        "created_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "company_name": company_name,
        "job_url": job_url,
        "job_id": job_id,
        "job_title": job_title,
        "application_deadline": application_deadline,
        "published_date": published_date,
        "vacancy": vacancy,
        "salary": salary,
        "job_location": job_location,
        "address": address,
        "experience": experience,
        "requirement": requirement,
        "industry": industry,
        "employee_size": employee_size,
    }

    logger.info(f"Scraped: {company_name} | {job_title}")
    logger.info(f"  Salary: {salary}")
    logger.info(f"  Industry: {industry}")
    logger.info(f"  Employee Size: {employee_size}")
    logger.info(f"  Experience: {experience[:80] if experience != 'N/A' else 'N/A'}")
    logger.info(
        f"  Requirement: {requirement[:120].replace(chr(10), ' ') if requirement != 'N/A' else 'N/A'}"
    )
    stats.increment_scraped()
    return job_data


def scrape_job_details(job_url, retry_count=0, driver=None):
    own_driver = driver is None
    active_driver = driver

    try:
        if active_driver is None:
            active_driver = make_chrome_driver()
        return scrape_job_details_with_driver(active_driver, job_url)

    except Exception as e:
        logger.error(f"Error scraping {job_url}: {e}")
        if retry_count + 1 < MAX_RETRIES:
            time.sleep(2)
            if own_driver and active_driver:
                active_driver.quit()
                active_driver = None
            return scrape_job_details(
                job_url, retry_count + 1, driver if not own_driver else None
            )
        stats.increment_failed()
        return None

    finally:
        if own_driver and active_driver:
            active_driver.quit()


# ============================================================================
# WORKER THREAD
# ============================================================================

class ScraperWorker(Thread):
    def __init__(self, worker_id, job_queue, db_manager):
        super().__init__(daemon=True)
        self.worker_id = worker_id
        self.job_queue = job_queue
        self.db_manager = db_manager
        self.name = f"Worker-{worker_id}"
        self.driver = None

    def run(self):
        logger.info("Worker started")
        try:
            self.driver = make_chrome_driver()

            while True:
                got_item = False
                try:
                    item = self.job_queue.get(timeout=2)
                    got_item = True

                    if item is None:
                        break

                    job_url, should_scrape = item

                    if should_scrape:
                        job_data = scrape_job_details(job_url, driver=self.driver)
                        if job_data:
                            append_job_backup(job_data)
                            self.db_manager.insert_job_realtime(job_data)
                    else:
                        stats.increment_skipped_existing()

                    time.sleep(DELAY_BETWEEN_JOBS)

                except Empty:
                    continue
                except Exception as e:
                    logger.error(f"Worker error: {e}")
                finally:
                    if got_item:
                        self.job_queue.task_done()

        finally:
            if self.driver:
                self.driver.quit()

        logger.info("Worker stopped")


# ============================================================================
# DISPLAY FUNCTIONS
# ============================================================================

def display_detailed_view(df):
    print("\n" + "=" * 120)
    print("DETAILED VIEW - SAMPLE JOBS")
    print("=" * 120 + "\n")

    for idx, (_, row) in enumerate(df.iterrows(), 1):
        print(f"\n{'-' * 120}")
        print(f"JOB #{idx}")
        print(f"{'-' * 120}")
        print(f"  Job ID:                  {row['job_id']}")
        print(f"  Company:                 {row['company_name']}")
        print(f"  Position:                {row['job_title']}")
        print(f"  Industry:                {row['industry']}")
        print(f"  Employee Size:           {row['employee_size']}")
        print(f"  Location:                {row['job_location']}")
        print(f"  Address:                 {row['address']}")
        print(f"  Vacancy:                 {row['vacancy']}")
        print(f"  Salary:                  {row['salary']}")
        print(f"  Published Date:          {row['published_date']}")
        print(f"  Application Deadline:    {row['application_deadline']}")
        print(f"  EXPERIENCE:              {row['experience']}")
        print("  REQUIREMENT:")
        print(f"{row['requirement']}")
        print(f"  Scraped Date:            {row['created_date']}")
        print(f"  Job URL:                 {row['job_url']}")
        print(f"{'-' * 120}")


def display_data_table(df):
    print("\n" + "=" * 150)
    print("SAMPLE JOBS TABLE")
    print("=" * 150 + "\n")

    display_df = df[[
        "job_id", "company_name", "job_title",
        "job_location", "salary", "industry", "experience", "requirement",
    ]].copy()

    for column, length in {
        "company_name": 20,
        "job_title": 25,
        "salary": 30,
        "industry": 25,
        "experience": 35,
        "requirement": 80,
    }.items():
        display_df[column] = display_df[column].apply(
            lambda x: str(x).replace("\n", " | ")[:length]
        )

    print(display_df.to_string(index=True))
    print("\n" + "=" * 150 + "\n")


# ============================================================================
# TEST MODE
# ============================================================================

def run_test_mode():
    global test_results_df

    print("\n" + "=" * 80)
    print("TEST MODE - COLLECTING 10 SAMPLE JOBS")
    print("=" * 80 + "\n")

    db_manager = DatabaseManager(DB_CONFIG)

    print("Testing database connection...")
    if not db_manager.test_connection():
        print("Database connection failed!")
        return None
    print("Database connection successful!\n")

    print("Verifying database schema...")
    db_manager.ensure_schema()
    print()

    print("Fetching existing job IDs...")
    db_manager.get_existing_job_ids()
    print()

    print("Scraping first page for sample jobs...")
    job_urls = scrape_list_pages(1, test_mode=True)
    print()

    if not job_urls:
        print("No job URLs found!")
        return None

    print(f"Found {len(job_urls)} job URLs\n")
    print(f"Scraping detailed information ({min(TEST_JOB_LIMIT, len(job_urls))} jobs)...\n")

    test_results = []
    driver = None

    try:
        driver = make_chrome_driver()
        for idx, job_url in enumerate(job_urls[:TEST_JOB_LIMIT], 1):
            print(f"  [{idx}/{min(TEST_JOB_LIMIT, len(job_urls))}] {job_url}")
            job_data = scrape_job_details(job_url, driver=driver)
            if job_data:
                test_results.append(job_data)
            time.sleep(DELAY_BETWEEN_JOBS)
    finally:
        if driver:
            driver.quit()

    if test_results:
        test_results_df = pd.DataFrame(test_results)
        print(f"\nSuccessfully scraped {len(test_results)} jobs!\n")
        display_data_table(test_results_df)
        display_detailed_view(test_results_df)
        stats.print_summary(test_mode=True)
        return test_results_df

    print("No test data collected.")
    return None


# ============================================================================
# APPROVAL & FULL SCRAPE
# ============================================================================

def show_approval_dialog():
    print("\n" + "=" * 80)
    print("APPROVAL REQUIRED BEFORE FULL SCRAPE")
    print("=" * 80 + "\n")
    print("Please review the test data shown above:")
    print("  - Is the SALARY field populated correctly (or 'N/A' if genuinely not listed)?")
    print("  - Is the INDUSTRY field populated correctly?")
    print("  - Is the EMPLOYEE SIZE field populated correctly?")
    print("  - Is the EXPERIENCE field populated correctly?")
    print("  - Does REQUIREMENT contain Education, Experience Details, Additional Requirements,")
    print("    Responsibilities & Context, and Skills & Expertise where available?")
    print("  - Are all other fields correct?")
    print("  - Ready for FULL SCRAPE (20 pages)?")
    print("\nNote: Full scrape will use 3 concurrent workers and real-time DB saving\n")

    while True:
        try:
            choice = input(
                "Type 'APPROVE' to start full scrape or 'REJECT' to cancel: "
            ).strip().upper()
        except EOFError:
            print("\nNo approval input received. Scraping cancelled.\n")
            return False

        if choice == "APPROVE":
            return True
        if choice == "REJECT":
            print("\nREJECTED! Check the data and try again.\n")
            return False
        print("Invalid input. Please type 'APPROVE' or 'REJECT'")


def run_full_scrape():
    print("\n" + "=" * 80)
    print("STARTING FULL SCRAPE (20 PAGES)")
    print("=" * 80 + "\n")

    global stats
    stats = ScraperStats()

    db_manager = DatabaseManager(DB_CONFIG)

    print("STEP 0: Verifying database schema...")
    db_manager.ensure_schema()
    print()

    print("STEP 1: Fetching existing job IDs...")
    existing_job_ids = db_manager.get_existing_job_ids()
    print()

    print("STEP 2: Scraping all 20 pages...")
    job_urls = scrape_list_pages(TOTAL_PAGES, test_mode=False)
    print()

    print("STEP 3: Finding NEW jobs...")
    jobs_to_scrape = []
    for url in job_urls:
        job_id = extract_job_id_from_url(url)
        if job_id and job_id not in existing_job_ids:
            jobs_to_scrape.append((url, True))
            stats.increment_new_jobs()
        else:
            jobs_to_scrape.append((url, False))

    print(f"Found {len(jobs_to_scrape)} total jobs, {stats.new_jobs_found} are NEW\n")

    print(f"STEP 4: Setting up {NUM_WORKERS} worker threads...")
    job_queue = Queue()
    workers = []

    for i in range(1, NUM_WORKERS + 1):
        worker = ScraperWorker(i, job_queue, db_manager)
        worker.start()
        workers.append(worker)

    print(f"{NUM_WORKERS} workers started\n")

    print("STEP 5: Processing jobs...")
    for job_url, should_scrape in jobs_to_scrape:
        job_queue.put((job_url, should_scrape))

    print("Waiting for all jobs to complete...")
    job_queue.join()

    print("Stopping workers...")
    for _ in range(NUM_WORKERS):
        job_queue.put(None)

    job_queue.join()

    for worker in workers:
        worker.join(timeout=10)

    print("\nFULL SCRAPE COMPLETED")
    stats.print_summary(test_mode=False)

    print("=" * 80)
    print("All done! Your database has been updated.")
    print("=" * 80)


# ============================================================================
# MAIN EXECUTION
# ============================================================================

if __name__ == "__main__":
    print("\n" + "=" * 80)
    print("BD JOBS SCRAPER - FIXED PAGINATION VERSION")
    print("USING YOUR ORIGINAL WORKING NEXT BUTTON CODE")
    print("=" * 80)

    test_results_df = run_test_mode()

    if test_results_df is not None and len(test_results_df) > 0:
        if show_approval_dialog():
            run_full_scrape()
        else:
            print("Scraping cancelled.")
    else:
        print("Test mode failed.")

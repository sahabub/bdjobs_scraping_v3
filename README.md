# BDJobs Scraper

A multi-threaded web scraper that extracts job listings from [bdjobs.com](https://bdjobs.com) and stores them in a PostgreSQL database with real-time inserts and JSONL backup.

## Features

- **Multi-threaded scraping** — 3 concurrent worker threads for faster detail page processing
- **Headless Chrome** via Selenium with anti-detection headers
- **Real-time database inserts** — each job is saved to PostgreSQL immediately after scraping
- **Duplicate detection** — skips jobs already in the database using `ON CONFLICT`
- **JSONL backup** — every scraped job is also appended to a local backup file
- **Retry logic** — configurable retries for both list pages and detail pages
- **Test mode** — scrapes 2 sample jobs for review before committing to a full run
- **Approval workflow** — requires manual approval after test mode before full scrape begins

## Extracted Fields

| Field | Description |
|-------|-------------|
| `job_id` | Unique job ID from the URL |
| `company_name` | Hiring company |
| `job_title` | Position title |
| `salary` | Salary or "Negotiable" |
| `industry` | Company industry (e.g. Garments/ Textile) |
| `employee_size` | Company size range (e.g. 501-1000) |
| `job_location` | Job location |
| `address` | Company address |
| `vacancy` | Number of openings |
| `experience` | Required experience |
| `requirement` | Full structured requirements (Education, Experience, Additional Requirements, Responsibilities & Context, Skills & Expertise) |
| `application_deadline` | Application deadline date |
| `published_date` | Job publish date |
| `created_date` | Scrape timestamp |
| `job_url` | Direct link to job posting |

## Prerequisites

- **Python 3.8+**
- **Google Chrome** installed
- **PostgreSQL** server running locally

## Installation

1. Clone the repository:

   ```bash
   git clone https://github.com/<your-username>/bdjobs_scraping.git
   cd bdjobs_scraping
   ```

2. Install dependencies:

   ```bash
   pip install pandas psycopg2-binary beautifulsoup4 selenium webdriver-manager
   ```

3. Create the PostgreSQL table:

   ```sql
   CREATE TABLE bdjobs (
       id SERIAL PRIMARY KEY,
       created_date TEXT,
       company_name TEXT,
       job_url TEXT,
       job_id TEXT UNIQUE,
       job_title TEXT,
       application_deadline TEXT,
       published_date TEXT,
       vacancy TEXT,
       salary TEXT,
       job_location TEXT,
       address TEXT,
       experience TEXT,
       requirement TEXT,
       industry TEXT,
       employee_size TEXT
   );
   ```

## Configuration

Edit the constants at the top of `bdjobs_scraper.py`:

```python
DB_CONFIG = {
    "host": "localhost",
    "port": "5432",
    "dbname": "postgres",
    "user": "postgres",
    "password": "1234",
}

NUM_WORKERS = 3          # Concurrent scraping threads
TOTAL_PAGES = 40         # Pages to scrape in full mode
TEST_JOB_LIMIT = 2       # Jobs to scrape in test mode
MAX_RETRIES = 3          # Retry attempts per job
DELAY_BETWEEN_JOBS = 1.5 # Seconds between job requests
```

## Usage

```bash
python bdjobs_scraper.py
```

### Workflow

1. **Test Mode** — Scrapes 2 sample jobs from the first page and displays detailed results
2. **Review** — You review the output to verify all fields are extracted correctly
3. **Approval** — Type `APPROVE` to start the full scrape or `REJECT` to cancel
4. **Full Scrape** — Scrapes all configured pages with 3 worker threads, saving each job to the database in real-time

### Sample Output

```
JOB #1
--------------------------------------------------------
  Job ID:                  1525530
  Company:                 Islamic Relief Bangladesh
  Position:                Assistant Admin and Logistics Officer
  Industry:                NGO/ Development
  Employee Size:           501-1000
  Location:                Noakhali (Hatiya)
  Salary:                  Tk. 69228 (Monthly)
  Experience:              At least 3 years
  ...
```

## Project Structure

```
bdjobs_scraping/
├── bdjobs_scraper.py                              # Main scraper script
├── bdjobs_scraped_backup.jsonl                     # Auto-generated JSONL backup
├── Bdjobs_scraping_updated_salary_final.ipynb      # Original notebook (reference)
└── README.md
```

## Tech Stack

- **Selenium** + **ChromeDriver** — browser automation & JS-rendered page scraping
- **BeautifulSoup** — HTML parsing & field extraction
- **psycopg2** — PostgreSQL database driver
- **pandas** — tabular display of scraped data
- **webdriver-manager** — automatic ChromeDriver version management
- **threading** — concurrent worker pool for parallel scraping

## License

This project is for educational and personal use only. Please respect [bdjobs.com](https://bdjobs.com)'s terms of service when using this scraper.

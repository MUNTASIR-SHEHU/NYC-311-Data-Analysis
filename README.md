# NYC 311 Service Requests — Data Cleaning, Profiling, Visualization, and Statistical Analysis

## Project title
**Data Cleaning, Profiling, Visualization, and Statistical Analysis Using SQL and Python**

## Description
This academic project analyses the archived NYC 311 Service Requests dataset obtained through Kaggle. It demonstrates a reproducible workflow using SQLite and Python: raw-data ingestion, data-quality checks, cleaning, feature engineering, profiling, visualization, hypothesis testing, correlation, regression, and reporting.

The project uses the downloaded archive as its schema authority. The CSV header must match the notebook's 46-column mapping exactly; a mismatch stops ingestion rather than silently reordering or discarding fields. The current live NYC Open Data schema may differ from this older archived snapshot.

## Archived schema note

The Kaggle file profile supplied for this project reports 46 columns. The notebook's strict CSV header mapping contains those same 46 archived field names in the expected order. The profile also reports six distinct Borough values; the known `Unspecified` label is retained as an unassigned location, not treated as an invalid borough. Its exact frequency is reported during profiling. The Kaggle data dictionary specifies `Created Date` and `Closed Date` as `MM/DD/YY HH:MM:SS AM/PM`; the notebook parser explicitly supports that format and runs AM/PM/two-digit-year self-tests before ingestion. The dictionary lists common status values followed by `+`, indicating that the list is not exhaustive. The Kaggle profile reports six distinct status values, so the strict unexpected-status whitelist remains disabled until all six actual labels are inspected from the CSV.

The Kaggle page identifies this as an older archived snapshot. The Kaggle profile's displayed Created Date range (22 September 2019 to 1 December 2019) should be checked against raw CSV values before describing the extract's full temporal coverage as 2010–2019.

## Technologies
- **Python 3.12** and Jupyter
- **SQLite** through Python's built-in `sqlite3` module
- **pandas** and **NumPy** for bounded analysis data and numerical work
- **Matplotlib** and **Seaborn** for visualizations
- **SciPy** for hypothesis tests and correlations
- **Statsmodels** for regression inference
- **scikit-learn** for train/test splitting and evaluation metrics
- **ydata-profiling** for the HTML profile report

All direct Python dependencies used by the notebook are already represented in `requirements.txt`. SQLite requires no separate pip package.

## Project structure
```text
NYC-311-Data-Analysis/
├── data/
│   ├── raw/
│   │   ├── 53.archive
│   │   └── 311-service-requests-from-2010-to-present.csv  # after extraction
│   └── processed/
│       └── nyc311.sqlite
├── notebooks/
│   └── NYC311_analysis.ipynb
├── reports/
│   ├── nyc311_profile.html
│   ├── nyc311_summary_report.pdf
│   └── viz*.png
├── sql/
│   └── nyc311_sql_tasks.sql
├── requirements.txt
├── .gitignore
└── README.md
```

## Environment setup
1. Use Python 3.12.
2. Create and activate the project virtual environment:
   ```bash
   python3.12 -m venv .venv
   source .venv/bin/activate
   ```
3. Install the declared dependencies:
   ```bash
   python -m pip install --upgrade pip
   pip install -r requirements.txt
   ```
4. Start Jupyter from the project root:
   ```bash
   jupyter notebook
   ```
5. Open `notebooks/NYC311_analysis.ipynb` and run it from top to bottom.

## Data preparation and storage
The archive is expected at `data/raw/53.archive`. Extract it manually on a machine with adequate free storage, placing the CSV at:

`data/raw/311-service-requests-from-2010-to-present.csv`

The notebook does not extract the archive automatically. Before full ingestion, make sure there is enough free space for the extracted CSV, the SQLite database, SQLite journal/WAL files, and report outputs. Do not attempt full extraction or ingestion on a machine that cannot accommodate those files.

The notebook streams the CSV into SQLite in batches. It never loads the full CSV into pandas. Each committed batch updates an ingestion checkpoint in the same SQLite transaction; an interrupted run can resume from the last committed data row, provided the CSV file size and modification time have not changed.

SQLite stores a raw table and a separate cleaned table. Raw source rows are preserved. Cleaning and validation flags live in the derived table. Full-table aggregates are calculated in SQLite, while profiling, plots, hypothesis tests, and regression use explicitly bounded random samples where appropriate. The monthly and category volume charts use full-table SQL aggregates.

## Running the analysis
1. Place the extracted CSV at the expected path.
2. Confirm the archive header matches the 46-column mapping in Section 3 of the notebook.
3. Confirm the parser self-tests pass. The expected archived format is `MM/DD/YY HH:MM:SS AM/PM`; then review raw timestamp examples and parsing success rates before interpreting resolution durations.
4. Inspect observed borough and status values. `EXPECTED_STATUSES` is intentionally empty until the archived category labels have been verified; populate it in the notebook only after that check.
5. Run notebook cells in order. The SQL file supplies the DDL; the notebook performs checkpointed CSV ingestion and batched SQL cleaning using registered parsing functions.
6. Review data-quality flags and statistical assumptions before using the results in the written report.

The companion SQL script includes schema creation, a set-based version of the cleaning transformation, validation queries, and analytical queries. Its cleaning section calls three scalar functions (`parse_nyc_timestamp`, `safe_float`, and `is_unexpected_status`) registered by the notebook. The notebook itself uses batched execution of the equivalent transformation so large imports can be resumed.

## Planned / generated deliverables
- `sql/nyc311_sql_tasks.sql` — SQLite schema, cleaning, validation, and analysis queries
- `notebooks/NYC311_analysis.ipynb` — reproducible end-to-end workflow
- `reports/nyc311_profile.html` — automated profiling report
- `reports/nyc311_summary_report.pdf` — concise 2–3 page summary (generated after successful statistical analyses)
- `reports/viz*.png` — required visualizations and optional diagnostics
- `README.md` — reproduction instructions

The HTML profile, figures, and PDF are generated only after the data has been extracted and the relevant notebook cells have run successfully. No empirical findings are stored as pre-filled notebook outputs.

## Statistical design and limitations
- Welch's one-way ANOVA compares mean non-negative resolution durations across selected common complaint types.
- A chi-square test of independence tests association between complaint type and borough; Cramér's V is reported as an effect size.
- Pearson and Spearman correlations are calculated for numeric features. A supplementary ZIP-month Spearman analysis is exploratory because observations repeat across ZIP codes and months.
- An OLS model predicts `log1p(resolution_days)` using complaint type, borough, agency, and creation-time features. ZIP-clustered standard errors are used where possible, with a robust fallback.
- Requests without a valid closure timestamp are excluded from duration models; this creates closed-request selection bias and reflects right-censoring in the archived snapshot.
- The data are observational. Statistical associations do not establish causation. Report effect sizes and practical significance alongside p-values.

## Git tracking
The provided `.gitignore` excludes virtual environments, caches, and raw/processed data, while leaving final HTML, PDF, and visualization outputs trackable. Do not commit the large raw archive or generated SQLite database unless the course explicitly requires them.

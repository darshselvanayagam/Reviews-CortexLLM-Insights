# Reviews-CortexLLM-Insights

An end-to-end hotel review analytics pipeline using Snowflake Cortex LLM, Claude AI, Medallion Architecture, and Apache Airflow.

## Architecture
exit
exit
cat > README.md << 'EOF'
# Reviews-CortexLLM-Insights

An end-to-end hotel review analytics pipeline using Snowflake Cortex LLM, Claude AI, Medallion Architecture, and Apache Airflow.

## Architecture

CSV → Snowflake Stage → Bronze → Silver (Claude AI enrichment) → Gold → PDF Report

## Tech Stack

- **Snowflake** — Data warehouse, Medallion Architecture (Bronze/Silver/Gold)
- **Snowflake Cortex LLM** — Sentiment analysis and review summarization
- **Claude AI (Anthropic)** — Text-to-SQL natural language querying
- **Apache Airflow** — Pipeline orchestration and scheduling
- **Python** — Pipeline logic, PDF report generation
- **ReportLab** — PDF report generation

## Project Structure

Reviews-CortexLLM-Insights/
├── data/
│   ├── review-generator.py     # Generates sample hotel reviews
│   └── sample_reviews.csv      # Sample data (10 reviews)
├── airflow/
│   ├── docker-compose.yml      # Airflow setup
│   ├── requirements.txt        # Python dependencies
│   └── dags/
│       └── hotel_reviews_dag.py # Airflow DAG
└── hotel_reviews_report.pdf    # Sample generated report

## Pipeline Phases

- **Phase 1 — Bronze**: Load raw hotel reviews from CSV via Snowflake internal stage
- **Phase 2 — Silver**: Dimensional modeling enriched with Claude AI sentiment and summaries
- **Phase 3 — Gold**: Aggregated hotel performance metrics in FACT_REVIEW_SUMMARY
- **Phase 4 — Report**: Auto-generated PDF report with hotel rankings and AI summaries
- **Phase 5 — Airflow**: Daily scheduled pipeline orchestrating all phases

## Setup

1. Clone the repo
2. Create a .env file in airflow/ with your credentials:

SF_ACCOUNT=your_snowflake_account
SF_USER=your_username
SF_PASSWORD=your_password
SF_WAREHOUSE=COMPUTE_WH
SF_DATABASE=HOTEL_REVIEWS_DB
SF_SCHEMA=REVIEWS
ANTHROPIC_API_KEY=your_anthropic_key

3. Run Airflow:

cd airflow
docker compose up airflow-init
docker compose up webserver scheduler -d

4. Trigger the DAG at http://localhost:8081

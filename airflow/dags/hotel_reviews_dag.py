from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import snowflake.connector
import anthropic
import time
import os
from reportlab.lib.pagesizes import letter
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer
from reportlab.lib.units import inch

default_args = {
    'owner': 'darshini',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def get_snowflake_conn():
    return snowflake.connector.connect(
        account=os.environ['SF_ACCOUNT'],
        user=os.environ['SF_USER'],
        password=os.environ['SF_PASSWORD'],
        warehouse=os.environ['SF_WAREHOUSE'],
        database=os.environ['SF_DATABASE'],
        schema=os.environ['SF_SCHEMA']
    )

def load_bronze():
    conn = get_snowflake_conn()
    cursor = conn.cursor()
    cursor.execute("""
        COPY INTO RAW_REVIEWS (HOTEL_NAME, REVIEWER_NAME, REVIEW_DATE, RATING, REVIEW_TEXT)
        FROM @REVIEWS_STAGE/sample_reviews.csv.gz
        FILE_FORMAT = REVIEWS_CSV_FORMAT
        ON_ERROR = 'CONTINUE'
        FORCE = TRUE
    """)
    print(f"Bronze: {cursor.rowcount} rows loaded")
    cursor.close()
    conn.close()

def load_silver():
    import json
    conn = get_snowflake_conn()
    cursor = conn.cursor()
    claude_client = anthropic.Anthropic(api_key=os.environ['ANTHROPIC_API_KEY'])

    cursor.execute("TRUNCATE TABLE DIM_HOTEL")
    cursor.execute("INSERT INTO DIM_HOTEL (HOTEL_NAME) SELECT DISTINCT HOTEL_NAME FROM RAW_REVIEWS ORDER BY HOTEL_NAME")

    cursor.execute("TRUNCATE TABLE DIM_REVIEWER")
    cursor.execute("INSERT INTO DIM_REVIEWER (REVIEWER_NAME) SELECT DISTINCT REVIEWER_NAME FROM RAW_REVIEWS ORDER BY REVIEWER_NAME")

    cursor.execute("TRUNCATE TABLE DIM_DATE")
    cursor.execute("""
        INSERT INTO DIM_DATE
        SELECT DISTINCT
            TO_NUMBER(TO_CHAR(REVIEW_DATE, 'YYYYMMDD')),
            REVIEW_DATE,
            DAY(REVIEW_DATE),
            MONTH(REVIEW_DATE),
            TO_CHAR(REVIEW_DATE, 'MMMM'),
            QUARTER(REVIEW_DATE),
            YEAR(REVIEW_DATE)
        FROM RAW_REVIEWS
    """)

    cursor.execute("""
        SELECT r.REVIEW_ID, h.HOTEL_ID, rv.REVIEWER_ID,
               TO_NUMBER(TO_CHAR(r.REVIEW_DATE, 'YYYYMMDD')) AS DATE_ID,
               r.RATING, r.REVIEW_TEXT
        FROM RAW_REVIEWS r
        JOIN DIM_HOTEL h ON r.HOTEL_NAME = h.HOTEL_NAME
        JOIN DIM_REVIEWER rv ON r.REVIEWER_NAME = rv.REVIEWER_NAME
        ORDER BY r.REVIEW_ID
    """)
    reviews = cursor.fetchall()
    cursor.execute("TRUNCATE TABLE FACT_REVIEWS")

    for review in reviews:
        review_id, hotel_id, reviewer_id, date_id, rating, review_text = review
        time.sleep(1.5)
        message = claude_client.messages.create(
            model="claude-haiku-4-5-20251001",
            max_tokens=200,
            messages=[{
                "role": "user",
                "content": f"""Analyze this hotel review. Respond in JSON only with no explanation, no markdown, no backticks.
{{"sentiment": "POSITIVE or NEGATIVE or NEUTRAL", "sentiment_score": 0.0, "summary": "one sentence summary"}}
Review: {review_text}"""
            }]
        )
        raw_response = message.content[0].text.strip()
        print(f"Claude response: {raw_response}")
        if '```' in raw_response:
            raw_response = raw_response.split('```')[1]
            if raw_response.startswith('json'):
                raw_response = raw_response[4:]
        try:
            result = json.loads(raw_response)
        except json.JSONDecodeError:
            result = {'sentiment': 'NEUTRAL', 'sentiment_score': 0.0, 'summary': raw_response[:200] if raw_response else 'No summary available'}

        cursor.execute("""
            INSERT INTO FACT_REVIEWS
            (REVIEW_ID, HOTEL_ID, REVIEWER_ID, DATE_ID, RATING, REVIEW_TEXT,
             SENTIMENT, SENTIMENT_SCORE, REVIEW_SUMMARY, CREATED_AT)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP())
        """, (review_id, hotel_id, reviewer_id, date_id, rating, review_text,
              result['sentiment'], result['sentiment_score'], result['summary']))

    print(f"Silver: {len(reviews)} reviews enriched with Claude AI")
    cursor.close()
    conn.close()

def load_gold():
    conn = get_snowflake_conn()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE OR REPLACE TABLE FACT_REVIEW_SUMMARY AS
        SELECT
            h.HOTEL_NAME,
            COUNT(f.REVIEW_ID) AS TOTAL_REVIEWS,
            ROUND(AVG(f.RATING), 2) AS AVG_RATING,
            SUM(CASE WHEN f.SENTIMENT = 'POSITIVE' THEN 1 ELSE 0 END) AS POSITIVE_COUNT,
            SUM(CASE WHEN f.SENTIMENT = 'NEUTRAL' THEN 1 ELSE 0 END) AS NEUTRAL_COUNT,
            SUM(CASE WHEN f.SENTIMENT = 'NEGATIVE' THEN 1 ELSE 0 END) AS NEGATIVE_COUNT,
            ROUND(AVG(f.SENTIMENT_SCORE), 3) AS AVG_SENTIMENT_SCORE
        FROM FACT_REVIEWS f
        JOIN DIM_HOTEL h ON f.HOTEL_ID = h.HOTEL_ID
        GROUP BY h.HOTEL_NAME
        ORDER BY AVG_RATING DESC
    """)
    print("Gold: FACT_REVIEW_SUMMARY aggregated")
    cursor.close()
    conn.close()

def generate_report():
    conn = get_snowflake_conn()
    cursor = conn.cursor()
    cursor.execute("""
        SELECT HOTEL_NAME, TOTAL_REVIEWS, AVG_RATING,
               POSITIVE_COUNT, NEUTRAL_COUNT, NEGATIVE_COUNT, AVG_SENTIMENT_SCORE
        FROM FACT_REVIEW_SUMMARY ORDER BY AVG_RATING DESC
    """)
    summary_data = cursor.fetchall()
    cursor.execute("""
        SELECT h.HOTEL_NAME, f.RATING, f.SENTIMENT, f.REVIEW_SUMMARY
        FROM FACT_REVIEWS f
        JOIN DIM_HOTEL h ON f.HOTEL_ID = h.HOTEL_ID
        ORDER BY f.RATING DESC LIMIT 10
    """)
    reviews = cursor.fetchall()

    filename = f"/opt/airflow/logs/hotel_reviews_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.pdf"
    doc = SimpleDocTemplate(filename, pagesize=letter)
    styles = getSampleStyleSheet()
    elements = []

    title_style = ParagraphStyle('CustomTitle', parent=styles['Title'],
                                  fontSize=24, textColor=colors.HexColor('#1F4E79'), spaceAfter=10)
    elements.append(Paragraph("Hotel Reviews Intelligence Report", title_style))
    elements.append(Paragraph(
        f"Generated on {datetime.now().strftime('%B %d, %Y at %H:%M')} | Powered by Snowflake Cortex LLM + Claude AI",
        styles['Normal']))
    elements.append(Spacer(1, 0.3 * inch))
    elements.append(Paragraph("Hotel Performance Summary", styles['Heading1']))
    elements.append(Spacer(1, 0.1 * inch))

    table_data = [["Hotel Name", "Total Reviews", "Avg Rating", "Positive", "Neutral", "Negative", "Avg Sentiment"]]
    for row in summary_data:
        table_data.append([row[0], str(row[1]), str(round(row[2], 2)),
                           str(row[3]), str(row[4]), str(row[5]), str(round(row[6], 3))])

    table = Table(table_data, colWidths=[2*inch, 0.9*inch, 0.8*inch, 0.7*inch, 0.7*inch, 0.7*inch, 0.9*inch])
    table.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#1F4E79')),
        ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('ALIGN', (0, 0), (-1, -1), 'CENTER'),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.HexColor('#EBF5FB')]),
        ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
        ('FONTSIZE', (0, 1), (-1, -1), 9),
    ]))
    elements.append(table)
    elements.append(Spacer(1, 0.3 * inch))
    elements.append(Paragraph("Top 10 Reviews with AI Summaries", styles['Heading1']))
    elements.append(Spacer(1, 0.1 * inch))

    review_data = [["Hotel", "Rating", "Sentiment", "AI Summary"]]
    for row in reviews:
        review_data.append([row[0], str(row[1]), row[2], Paragraph(str(row[3]), styles['Normal'])])

    review_table = Table(review_data, colWidths=[1.5*inch, 0.6*inch, 0.8*inch, 3.8*inch])
    review_table.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#1F4E79')),
        ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('ALIGN', (0, 0), (-1, -1), 'CENTER'),
        ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.HexColor('#EBF5FB')]),
        ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
        ('FONTSIZE', (0, 1), (-1, -1), 8),
    ]))
    elements.append(review_table)
    doc.build(elements)
    print(f"PDF Report generated: {filename}")
    cursor.close()
    conn.close()

with DAG(
    dag_id='hotel_reviews_pipeline',
    default_args=default_args,
    description='End-to-end hotel reviews pipeline with Cortex LLM enrichment',
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
    tags=['hotel', 'cortex', 'snowflake', 'llm']
) as dag:

    t1 = PythonOperator(task_id='load_bronze', python_callable=load_bronze)
    t2 = PythonOperator(task_id='load_silver', python_callable=load_silver)
    t3 = PythonOperator(task_id='load_gold', python_callable=load_gold)
    t4 = PythonOperator(task_id='generate_report', python_callable=generate_report)

    t1 >> t2 >> t3 >> t4

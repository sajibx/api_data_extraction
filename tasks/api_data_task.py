import json
import logging
import csv
import subprocess
from pathlib import Path
from datetime import datetime
import requests
import psycopg2
from airflow.exceptions import AirflowFailException

log = logging.getLogger(__name__)

DATA_ROOT = Path("/Users/ashiqurrahman/DE_Projects/airflow29_home/dags/api_data_extraction/data")
TMP = DATA_ROOT / "tmp"

def fetch_api_data(ts_nodash: str, url: str, out_dir: str) -> str:
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    csv_path = out_path / f"api_{ts_nodash}.csv"
    preview_path = out_path / f"api_preview_{ts_nodash}.txt"

    curl_cmd = [
        'curl',
        '--connect-timeout', '5',
        '--max-time', '15',
        url
    ]

    try:
        result = subprocess.run(
            curl_cmd,
            capture_output=True,
            text=True,
            timeout=20
        )

        if result.returncode != 0:
            raise AirflowFailException(f"curl failed: {result.stderr}")

        data = json.loads(result.stdout)

        if not data or not isinstance(data, list):
            raise AirflowFailException("API returned empty or invalid data")

        # Dynamic CSV columns
        columns = list(data[0].keys())

        # Save CSV
        with csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            for row in data:
                writer.writerow(row)

        # Save preview (first 5 rows)
        with preview_path.open("w", encoding="utf-8") as f:
            for row in data[:5]:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")

        log.info("API data saved as CSV: %s, preview TXT: %s", csv_path, preview_path)
        return str(csv_path)

    except subprocess.TimeoutExpired:
        raise AirflowFailException("curl command timed out")
    except json.JSONDecodeError as e:
        raise AirflowFailException(f"JSON parsing failed: {str(e)}")
    except Exception as e:
        raise AirflowFailException(f"fetch_api_data failed: {str(e)}")



def store_csv_to_db(ts_nodash: str,
                    csv_file: str,
                    dsn: str = "postgresql://postgres:0000@127.0.0.1:5432/sajib") -> int:
    """
    Read CSV file and store into PostgreSQL with extra columns:
        - datetime: timestamp of entry
        - access: default 'admin'
    """
    try:
        created_at = datetime.strptime(ts_nodash, "%Y%m%dT%H%M%S")
        csv_path = Path(csv_file)
        if not csv_path.exists():
            raise AirflowFailException(f"CSV file not found: {csv_file}")

        # Read CSV
        with csv_path.open("r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = []
            for row in reader:
                # Add extra columns
                row['datetime'] = created_at
                row['access'] = 'admin'
                rows.append(row)

        if not rows:
            log.warning("No rows found in CSV %s", csv_file)
            return 0

        # Dynamic columns for SQL
        columns = list(rows[0].keys())
        col_str = ", ".join(columns)
        placeholder = ", ".join(["%s"] * len(columns))

        # Store in Postgres
        with psycopg2.connect(dsn) as conn:
            with conn.cursor() as cur:
                # Create table dynamically if not exists
                col_defs = ", ".join([f"{col} TEXT" if col not in ["datetime"] else f"{col} TIMESTAMP" for col in columns])
                create_sql = f"CREATE TABLE IF NOT EXISTS public.posts ({col_defs}, PRIMARY KEY (id));"
                cur.execute(create_sql)

                # Insert rows
                insert_sql = f"""
                    INSERT INTO public.posts ({col_str})
                    VALUES ({placeholder})
                    ON CONFLICT (id) DO UPDATE SET
                    {', '.join([f"{col}=EXCLUDED.{col}" for col in columns if col != 'id'])};
                """
                cur.executemany(insert_sql, [[r[col] for col in columns] for r in rows])

        log.info("Stored %d rows from CSV into database", len(rows))
        return len(rows)

    except (csv.Error, psycopg2.Error) as e:
        raise AirflowFailException(str(e))
    except Exception as e:
        log.exception("store_csv_to_db failed")
        raise AirflowFailException(str(e))


def extract_and_save_posts_csv(ts_nodash: str,
                               dsn: str = "postgresql://postgres:0000@127.0.0.1:5432/sajib") -> str:
    """Extract all posts from database and save to CSV file"""
    try:
        TMP.mkdir(parents=True, exist_ok=True)
        output_file = TMP / f"posts_export_{ts_nodash}.csv"

        # Extract all data from posts table in one optimized query
        with psycopg2.connect(dsn) as conn:
            with conn.cursor() as cur:
                # Try to select from posts table directly and handle errors
                try:
                    cur.execute("SELECT * FROM public.posts ORDER BY id LIMIT 1")
                    # Get column names from cursor description
                    column_names = [desc[0] for desc in cur.description]
                    
                    # Now get all data efficiently
                    cur.execute("SELECT * FROM public.posts ORDER BY id")
                    
                    # Write CSV directly without loading all into memory at once
                    with output_file.open("w", newline="", encoding="utf-8") as f:
                        writer = csv.writer(f)
                        writer.writerow(column_names)  # Write header
                        
                        # Process in batches to avoid memory issues
                        batch_size = 1000
                        row_count = 0
                        while True:
                            rows = cur.fetchmany(batch_size)
                            if not rows:
                                break
                            writer.writerows(rows)
                            row_count += len(rows)
                    
                    if row_count == 0:
                        # Overwrite with empty message
                        output_file.write_text("No posts found in database.")
                        log.warning("No posts found in database")
                        return str(output_file)
                        
                except psycopg2.ProgrammingError:
                    # Table doesn't exist
                    output_file.write_text("Table 'posts' does not exist in database.")
                    log.warning("Table 'posts' does not exist in database")
                    return str(output_file)

        log.info("Exported %d posts to CSV: %s", row_count, output_file)
        return str(output_file)

    except psycopg2.Error as e:
        error_msg = f"Database error: {str(e)}"
        log.error(error_msg)
        raise AirflowFailException(error_msg)
    except Exception as e:
        error_msg = f"CSV export failed: {str(e)}"
        log.exception("extract_and_save_posts_csv failed")
        raise AirflowFailException(error_msg)
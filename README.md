# API Data Extraction Pipeline

This workspace contains Apache Airflow DAGs for extracting data from external APIs, processing it through a local PostgreSQL database, and exporting the results.

## Pipeline Overview

The API Data Extraction pipeline implements a complete ETL (Extract, Transform, Load) workflow:

1. **Extract**: Fetch data from external APIs using curl
2. **Transform**: Store data in CSV format with additional metadata
3. **Load**: Import CSV data into PostgreSQL database
4. **Export**: Extract processed data back to CSV for analysis

## Workspace Structure

```
api_data_extraction/
├── dags/
│   ├── api_data_pipeline.py    # Main API data processing DAG
│   └── deutch_pipeline.py      # German weather data pipeline
├── tasks/
│   ├── api_data_task.py        # API data processing functions
│   └── deutch_task.py          # Weather data processing functions
├── data/                       # Data storage directory
│   ├── api_*.csv              # Raw API data files
│   ├── api_preview_*.txt      # Data preview files
│   └── tmp/                   # Temporary processing files
└── README.md                  # This file
```

## Pipeline Workflow

### 1. API Data Fetching (`fetch_api_data`)
- **Purpose**: Retrieve data from external APIs
- **Method**: Uses curl with comprehensive timeout handling
- **Output**: 
  - CSV file with structured data (`api_YYYYMMDDTHHMMSS.csv`)
  - Preview file with first 5 records (`api_preview_YYYYMMDDTHHMMSS.txt`)
- **Features**:
  - Dynamic column detection from API response
  - JSON parsing and CSV conversion
  - Error handling for network timeouts and invalid data

### 2. Database Storage (`store_csv_to_db`)
- **Purpose**: Import CSV data into PostgreSQL database
- **Target**: `public.posts` table
- **Enhancements**: Adds metadata columns:
  - `datetime`: Timestamp of data ingestion
  - `access`: Access level (default: 'admin')
- **Features**:
  - Dynamic table creation based on CSV structure
  - Upsert functionality (INSERT ... ON CONFLICT DO UPDATE)
  - Primary key constraint on `id` column

### 3. Data Export (`extract_and_save_posts_csv`)
- **Purpose**: Export processed data from database to CSV
- **Method**: Optimized batch processing to handle large datasets
- **Output**: `posts_export_YYYYMMDDTHHMMSS.csv`
- **Features**:
  - Memory-efficient streaming (1000 rows per batch)
  - Dynamic column detection from database schema
  - Handles missing tables and empty datasets gracefully

## DAG Configuration

### api_data_pipeline.py
- **Owner**: sajib
- **Schedule**: Manual trigger (`schedule=None`)
- **Timeout**: 2 minutes per DAG run
- **Retries**: 0 (fail fast)
- **Catchup**: Disabled

## Database Configuration

### PostgreSQL Connection
- **Host**: 127.0.0.1:5432
- **Database**: sajib
- **User**: postgres
- **Password**: 0000
- **Schema**: public

### Table Structure
The pipeline creates a dynamic table structure based on API response:
```sql
CREATE TABLE IF NOT EXISTS public.posts (
    id TEXT PRIMARY KEY,           -- From API data
    userId TEXT,                   -- From API data  
    title TEXT,                    -- From API data
    body TEXT,                     -- From API data
    datetime TIMESTAMP,            -- Added by pipeline
    access TEXT                    -- Added by pipeline
);
```

## Usage Examples

### Running Individual Tasks
```bash
# Test API data fetching
cd api_data_extraction
python -c "from tasks.api_data_task import fetch_api_data; fetch_api_data('20250817T120000', 'https://jsonplaceholder.typicode.com/posts', 'data')"

# Test database storage
python -c "from tasks.api_data_task import store_csv_to_db; store_csv_to_db('20250817T120000', 'data/api_20250817T120000.csv')"

# Test data export
python -c "from tasks.api_data_task import extract_and_save_posts_csv; extract_and_save_posts_csv('20250817T120000')"
```

### DAG Validation
```bash
# Check DAG syntax
python dags/api_data_pipeline.py

# Airflow validation (if available)
airflow dags test api_data_pipeline
```

## File Naming Conventions

### Data Files
- **API CSV**: `api_YYYYMMDDTHHMMSS.csv` (e.g., `api_20250817T135539.csv`)
- **Preview**: `api_preview_YYYYMMDDTHHMMSS.txt`
- **Export**: `posts_export_YYYYMMDDTHHMMSS.csv`

### Timestamp Format
All files use `ts_nodash` format: `YYYYMMDDTHHMMSS` (e.g., `20250817T135539`)

## Error Handling

### Network Errors
- Curl timeout: 5s connect, 15s read, 20s subprocess timeout
- Automatic retry logic built into curl commands
- Fallback error messages written to output files

### Database Errors
- Connection failures raise `AirflowFailException`
- Missing tables handled gracefully with informative messages
- Transaction rollback on SQL errors

### File Errors
- Missing CSV files cause task failure
- Encoding issues handled with UTF-8 fallback
- Path creation with `mkdir(parents=True, exist_ok=True)`

## Performance Considerations

### Memory Management
- Large datasets processed in 1000-row batches
- Streaming CSV writes to avoid memory overflow
- Database cursors properly closed

### Query Optimization
- Direct table queries instead of schema introspection
- Indexed PRIMARY KEY for efficient upserts
- ORDER BY on ID column for consistent exports

## Monitoring and Logging

### Log Levels
- `log.info()`: Successful operations with metrics
- `log.warning()`: Non-fatal issues (empty datasets, missing tables)
- `log.error()`: Fatal errors before exceptions
- `log.exception()`: Full stack traces for debugging

### Metrics Tracked
- Number of records processed
- File sizes and paths
- Execution times
- Error rates and types

## Dependencies

### Python Packages
- `psycopg2`: PostgreSQL adapter
- `pathlib`: Path manipulation
- `csv`: CSV file handling
- `json`: JSON parsing
- `subprocess`: External command execution
- `airflow`: Workflow orchestration

### External Tools
- `curl`: HTTP request handling
- `PostgreSQL`: Database engine

## Security Notes

- Database credentials hardcoded (development environment)
- No sensitive data encryption
- Local network access only (127.0.0.1)
- No authentication on API endpoints

## Future Enhancements

- Environment-based configuration
- Data validation and quality checks
- Incremental data loading
- Error notification system
- Performance monitoring dashboard
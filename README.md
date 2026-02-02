# Sparkify Song Play Analysis (Redshift)

## Purpose

Sparkify is a music streaming startup that wants to analyze user activity and understand what songs users are listening to, when, and by whom.
This project builds an analytical data warehouse in Amazon Redshift that transforms raw JSON event logs and song metadata into a star schema optimized for analytical queries.

## Datasets

- Song data: `s3://udacity-dend/song_data` (JSON)
- Log data: `s3://udacity-dend/log_data` (JSON)
- Log JSONPaths: `s3://udacity-dend/log_json_path.json`
Note: The S3 bucket is in `us-west-2`. The COPY commands specify `REGION 'us-west-2'`.

## Schema Design

Star schema:

- Fact table: `songplays`
- Dimension tables: `users`, `songs`, `artists`, `time`

This design supports common analytics patterns (counts, trends over time, user behavior) with fewer joins than a normalized model.

## ETL Pipeline

The ETL pipeline consists of the following steps:

1. Create tables. Staging and analytical tables are created using create_tables.py.
2. Load staging tables. Raw JSON data is loaded from S3 into Redshift staging tables (staging_events, staging_songs) using the COPY command.
3. Transform and load analytics tables. Data is transformed and inserted into fact and dimension tables using SQL logic in etl.py.

## How to Run

1. Fill in `dwh.cfg` with your Redshift and IAM role details
2. Run:
   - `python create_tables.py`
   - `python etl.py`
   OR run
   - `run_project.ipynb`

## Example Analytics Queries

### 1 Most played songs
```sql
```sql
   SELECT s.title, COUNT(*) AS plays
   FROM songplays sp
   JOIN songs s ON sp.song_id = s.song_id
   GROUP BY 1
   ORDER BY plays DESC
   LIMIT 10;
```

### 2 Peak listening hours
```sql
```sql
   SELECT t.hour, COUNT(*) AS plays
   FROM songplays sp
   JOIN time t ON sp.start_time = t.start_time
   GROUP BY 1
   ORDER BY plays DESC;
```

### 3 Users on paid vs free tiers
```sql
```sql
SELECT level, COUNT(DISTINCT user_id) AS users
FROM users
GROUP BY 1;
```

---

## Data Modeling Decisions

Event-Driven Fact Table
The songplays table is built directly from staging_events filtered on page = 'NextSong'. Each song play event in the log produces exactly one row in the fact table.
Row counts are validated to ensure:

```sql
```sql
SELECT COUNT(*)
FROM staging_events
WHERE page = 'NextSong'
  AND ts IS NOT NULL;

SELECT COUNT(*) FROM songplays;
```

This confirms that no events are dropped or duplicated during fact table creation.

### Why songs and artists Are Derived from staging_events

The song metadata dataset (staging_songs) does not contain all songs referenced in the event logs. To avoid losing song play events, the songs and artists dimension tables are derived from staging_events.
This ensures:

- All songs and artists that users actually played are represented
- Song plays without metadata are still captured
- The fact table remains complete and event-driven
- Where available, metadata such as duration, year, and artist location is enriched from staging_songs.

### Deduplication Strategy

During development, duplicate rows in the songs table caused row multiplication in the songplays fact table. This was resolved by:
Generating stable IDs using deterministic hashes
Aggregating song metadata and grouping by derived song_id
Ensuring exactly one row per logical song and artist
This guarantees a 1-to-1 relationship between song play events and fact rows.

### Users Table Handling

Users can appear multiple times in the event log with different attributes (for example, subscription level changes). To prevent primary key violations, only the latest event per user is retained using a `ROW_NUMBER()` window function ordered by timestamp.

## Distribution and Performance Design

### Distribution Strategy

Given the relatively small dataset size (approximately 7,000 song play events), the schema prioritizes simplicity and correctness:

- The `songplays` fact table uses:
  - DISTSTYLE KEY
  - DISTKEY(song_id)
- Dimension tables are small enough that distribution choice has minimal impact at this scale.
This design supports efficient joins while remaining easy to scale.

---

### Sort Keys

Both the `songplays` and `time` tables use `start_time` as a sort key. This improves performance for time-based filtering and aggregation queries such as daily trends and peak usage analysis.

---

### Scalability Considerations

For larger datasets (tens or hundreds of millions of songplays), the model could be extended by:
Aligning distribution keys across fact and dimension tables
Using larger RA3 Redshift nodes
Introducing incremental loads instead of full reloads

### Text Encoding Considerations

Some song titles and artist names contain corrupted characters (for example, SinceritÃÂ©). This is caused by UTF-8 encoding issues present in the original source data.
The data loads successfully into Redshift and remains analytically correct. This limitation is documented rather than corrected to preserve data lineage.

## Data Quality Checks

After the ETL completes, basic validation checks are performed to ensure data completeness and integrity:

- Row count checks between staging and final tables
- Non-null checks on primary keys

Example checks:

```sql
-- staging_events should have the same row number as songplays
```sql
SELECT COUNT(*) FROM staging_events
WHERE page = 'NextSong'
  AND ts IS NOT NULL;

SELECT COUNT(*) FROM songplays
```md

-- songplays should not have null user or song IDs
```sql
SELECT COUNT(*)
FROM songplays
WHERE user_id IS NULL OR song_id IS NULL;

```md
-- users table should have unique user_id
```sql
SELECT user_id, COUNT(*)
FROM users
GROUP BY user_id
HAVING COUNT(*) > 1;
```

### Final Notes

This project demonstrates:

- Event-driven dimensional modeling
- Handling incomplete source data
- Preventing duplication in analytical joins
- Practical Amazon Redshift ETL design

The resulting schema is reliable, scalable, and optimized for analytical workloads.

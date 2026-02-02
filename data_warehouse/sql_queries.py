import configparser

config = configparser.ConfigParser()
config.read("dwh.cfg")

# -------------------------
# DROP TABLES
# -------------------------
staging_events_table_drop = "DROP TABLE IF EXISTS staging_events;"
staging_songs_table_drop = "DROP TABLE IF EXISTS staging_songs;"

songplay_table_drop = "DROP TABLE IF EXISTS songplays;"
user_table_drop     = "DROP TABLE IF EXISTS users;"
song_table_drop     = "DROP TABLE IF EXISTS songs;"
artist_table_drop   = "DROP TABLE IF EXISTS artists;"
time_table_drop     = "DROP TABLE IF EXISTS time;"


# -------------------------
# CREATE TABLES
# -------------------------
staging_events_table_create = """
CREATE TABLE IF NOT EXISTS staging_events (
    artist        VARCHAR,
    auth          VARCHAR,
    firstName     VARCHAR,
    gender        VARCHAR(1),
    itemInSession INT,
    lastName      VARCHAR,
    length        DOUBLE PRECISION,
    level         VARCHAR,
    location      VARCHAR,
    method        VARCHAR,
    page          VARCHAR,
    registration  BIGINT,
    sessionId     INT,
    song          VARCHAR,
    status        INT,
    ts            BIGINT,
    userAgent     VARCHAR(65535),
    userId        INT
);
"""

staging_songs_table_create = """
CREATE TABLE IF NOT EXISTS staging_songs (
    num_songs        INT,
    artist_id        VARCHAR,
    artist_latitude  DOUBLE PRECISION,
    artist_longitude DOUBLE PRECISION,
    artist_location  VARCHAR,
    artist_name      VARCHAR,
    song_id          VARCHAR,
    title            VARCHAR,
    duration         DOUBLE PRECISION,
    year             INT
);
"""

user_table_create = """
CREATE TABLE IF NOT EXISTS users (
    user_id    INT     PRIMARY KEY,
    first_name VARCHAR,
    last_name  VARCHAR,
    gender     VARCHAR(1),
    level      VARCHAR
);
"""

artist_table_create = """
CREATE TABLE IF NOT EXISTS artists (
    artist_id VARCHAR(50) PRIMARY KEY,
    name      VARCHAR,
    location  VARCHAR,
    latitude  DOUBLE PRECISION,
    longitude DOUBLE PRECISION
);
"""

song_table_create = """
CREATE TABLE IF NOT EXISTS songs (
    song_id   VARCHAR(50) PRIMARY KEY,
    title     VARCHAR,
    artist_id VARCHAR(50) REFERENCES artists(artist_id),
    year      INT,
    duration  DOUBLE PRECISION
);
"""

time_table_create = """
CREATE TABLE IF NOT EXISTS time (
    start_time TIMESTAMP PRIMARY KEY,
    hour       INT,
    day        INT,
    week       INT,
    month      INT,
    year       INT,
    weekday    INT
);
"""

songplay_table_create = """
CREATE TABLE IF NOT EXISTS songplays (
    songplay_id BIGINT IDENTITY(0,1) PRIMARY KEY,
    start_time  TIMESTAMP REFERENCES time(start_time),
    user_id     INT REFERENCES users(user_id),
    level       VARCHAR,
    song_id     VARCHAR(50) REFERENCES songs(song_id),
    artist_id   VARCHAR(50) REFERENCES artists(artist_id),
    session_id  INT,
    location    VARCHAR,
    user_agent  VARCHAR(65535)
)
DISTSTYLE KEY
DISTKEY(song_id)
SORTKEY(start_time);
"""


# -------------------------
# COPY (S3 -> STAGING)
# -------------------------
LOG_DATA     = config.get("S3", "LOG_DATA")
LOG_JSONPATH = config.get("S3", "LOG_JSONPATH")
SONG_DATA    = config.get("S3", "SONG_DATA")

IAM_ROLE_ARN = config.get("IAM_ROLE", "ARN")
COPY_REGION  = config.get("COPY_OPTIONS", "REGION", fallback="us-west-2")

staging_events_copy = f"""
COPY staging_events
FROM '{LOG_DATA}'
IAM_ROLE '{IAM_ROLE_ARN}'
FORMAT AS JSON '{LOG_JSONPATH}'
REGION '{COPY_REGION}'
TIMEFORMAT AS 'epochmillisecs'
TRUNCATECOLUMNS
BLANKSASNULL
EMPTYASNULL;
"""

staging_songs_copy = f"""
COPY staging_songs
FROM '{SONG_DATA}'
IAM_ROLE '{IAM_ROLE_ARN}'
FORMAT AS JSON 'auto'
REGION '{COPY_REGION}'
TRUNCATECOLUMNS
BLANKSASNULL
EMPTYASNULL;
"""


# -------------------------
# INSERT (STAGING -> FINAL)
# -------------------------

# Dimensions
user_table_insert = """
INSERT INTO users (user_id, first_name, last_name, gender, level)
SELECT
    userId    AS user_id,
    firstName AS first_name,
    lastName  AS last_name,
    gender,
    level
FROM (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY userId ORDER BY ts DESC, sessionId DESC, itemInSession DESC) AS rn
    FROM staging_events
    WHERE page = 'NextSong'
      AND userId IS NOT NULL
) t
WHERE rn = 1;

"""

song_table_insert = """
INSERT INTO songs (song_id, title, artist_id, year, duration)
SELECT
    'EVT_' || MD5(LOWER(TRIM(e.song)) || '|' || LOWER(TRIM(e.artist))) AS song_id,
    MAX(e.song) AS title,
    'EVT_' || MD5(LOWER(TRIM(e.artist))) AS artist_id,
    MAX(ss.year) AS year,
    MAX(COALESCE(ss.duration, e.length)) AS duration
FROM staging_events e
LEFT JOIN (
    SELECT
        LOWER(TRIM(title))       AS title_norm,
        LOWER(TRIM(artist_name)) AS artist_norm,
        MAX(year)                AS year,
        MAX(duration)            AS duration
    FROM staging_songs
    WHERE title IS NOT NULL
      AND artist_name IS NOT NULL
    GROUP BY LOWER(TRIM(title)), LOWER(TRIM(artist_name))
) ss
  ON LOWER(TRIM(e.song))   = ss.title_norm
 AND LOWER(TRIM(e.artist)) = ss.artist_norm
WHERE e.page = 'NextSong'
  AND e.song IS NOT NULL
  AND e.artist IS NOT NULL
GROUP BY 1, 3;


"""

artist_table_insert = """
INSERT INTO artists (artist_id, name, location, latitude, longitude)
SELECT DISTINCT
    'EVT_' || MD5(LOWER(TRIM(e.artist))) AS artist_id,
    e.artist AS name,
    ss.artist_location  AS location,
    ss.artist_latitude  AS latitude,
    ss.artist_longitude AS longitude
FROM staging_events e
LEFT JOIN (
    SELECT
        LOWER(TRIM(artist_name)) AS artist_name_norm,
        MAX(artist_location)     AS artist_location,
        MAX(artist_latitude)     AS artist_latitude,
        MAX(artist_longitude)    AS artist_longitude
    FROM staging_songs
    WHERE artist_name IS NOT NULL
    GROUP BY LOWER(TRIM(artist_name))
) ss
  ON LOWER(TRIM(e.artist)) = ss.artist_name_norm
WHERE e.page = 'NextSong'
  AND e.artist IS NOT NULL;
"""



time_table_insert = """
INSERT INTO time (start_time, hour, day, week, month, year, weekday)
SELECT DISTINCT
    TIMESTAMP 'epoch' + (ts/1000) * INTERVAL '1 second' AS start_time,
    EXTRACT(hour    FROM TIMESTAMP 'epoch' + (ts/1000) * INTERVAL '1 second') AS hour,
    EXTRACT(day     FROM TIMESTAMP 'epoch' + (ts/1000) * INTERVAL '1 second') AS day,
    EXTRACT(week    FROM TIMESTAMP 'epoch' + (ts/1000) * INTERVAL '1 second') AS week,
    EXTRACT(month   FROM TIMESTAMP 'epoch' + (ts/1000) * INTERVAL '1 second') AS month,
    EXTRACT(year    FROM TIMESTAMP 'epoch' + (ts/1000) * INTERVAL '1 second') AS year,
    EXTRACT(weekday FROM TIMESTAMP 'epoch' + (ts/1000) * INTERVAL '1 second') AS weekday
FROM staging_events
WHERE page = 'NextSong'
  AND ts IS NOT NULL;
"""

# Fact: songplays
songplay_table_insert = """
INSERT INTO songplays (
    start_time, user_id, level, song_id, artist_id, session_id, location, user_agent
)
SELECT
    TIMESTAMP 'epoch' + (e.ts / 1000) * INTERVAL '1 second' AS start_time,
    e.userId    AS user_id,
    e.level     AS level,
    s.song_id   AS song_id,
    a.artist_id AS artist_id,
    e.sessionId AS session_id,
    e.location  AS location,
    e.userAgent AS user_agent
FROM staging_events e
LEFT JOIN artists a
    ON a.name = e.artist
LEFT JOIN songs s
    ON s.title = e.song
   AND s.artist_id = a.artist_id
WHERE e.page = 'NextSong'
AND e.ts IS NOT NULL;
"""


# -------------------------
# QUERY LISTS
# -------------------------
create_table_queries = [
    staging_events_table_create,
    staging_songs_table_create,
    user_table_create,
    artist_table_create,
    song_table_create,
    time_table_create,
    songplay_table_create,
]

drop_table_queries = [
    staging_events_table_drop,
    staging_songs_table_drop,
    songplay_table_drop,
    user_table_drop,
    song_table_drop,
    artist_table_drop,
    time_table_drop,
]

copy_table_queries = [
    staging_events_copy,
    staging_songs_copy,
]

insert_table_queries = [
    user_table_insert,
    artist_table_insert,
    song_table_insert,
    time_table_insert,
    songplay_table_insert,
]
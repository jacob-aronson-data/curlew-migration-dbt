import os
import tempfile
import requests
import duckdb

STUDY_ID = 42451582
BASE_URL = "https://www.movebank.org/movebank/service/direct-read"

MB_USER = os.environ["MOVEBANK_USERNAME"]
MB_PASS = os.environ["MOVEBANK_PASSWORD"]
MD_TOKEN = os.environ["MOTHERDUCK_TOKEN"]

ENTITIES = {
    "raw_study": {"entity_type": "study", "study_id": STUDY_ID},
    "raw_individuals": {"entity_type": "individual", "study_id": STUDY_ID},
    "raw_deployments": {"entity_type": "deployment", "study_id": STUDY_ID},
    "raw_tags": {"entity_type": "tag", "study_id": STUDY_ID},
    "raw_events": {
        "entity_type": "event",
        "study_id": STUDY_ID,
        "attributes": "all",
    },
}

con = duckdb.connect("md:movebank_db", config={"motherduck_token": MD_TOKEN})
con.execute("CREATE SCHEMA IF NOT EXISTS movebank_db.raw_movebank;")

with requests.Session() as session:
    session.auth = (MB_USER, MB_PASS)
    for table_name, params in ENTITIES.items():
        print(f"Downloading {table_name}...")
        resp = session.get(BASE_URL, params=params, stream=True, timeout=300)
        resp.raise_for_status()

        with tempfile.NamedTemporaryFile(mode="wb", suffix=".csv", delete=False) as tmp:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    tmp.write(chunk)
            tmp_path = tmp.name

        try:
            con.execute(f"""
                CREATE OR REPLACE TABLE movebank_db.raw_movebank.{table_name} AS
                SELECT *, current_timestamp AS _ingested_at
                FROM read_csv_auto('{tmp_path}', all_varchar=true);
            """)
            row_count = con.execute(
                f"SELECT COUNT(*) FROM movebank_db.raw_movebank.{table_name}"
            ).fetchone()[0]
            print(f"Loaded {row_count:,} rows into movebank_db.raw_movebank.{table_name}")
        finally:
            os.remove(tmp_path)

con.close()
print("Done!")

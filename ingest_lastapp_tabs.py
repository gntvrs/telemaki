import os
import json
import time
import uuid
import requests
from datetime import datetime, timedelta, timezone
from dateutil import parser as dtparser

from google.cloud import bigquery

BASE_URL = "https://api.last.app/v2"

def utc_now() -> datetime:
    return datetime.now(timezone.utc)

def iso(dt: datetime) -> str:
    # ISO 8601 para la API
    return dt.astimezone(timezone.utc).isoformat()

class LastAppClient:
    def __init__(self, token: str, location_id: str):
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {token}",
            # Importante: la spec usa header locationID (además del query locationId)
            "locationID": location_id,
            "Content-Type": "application/json",
        })
        self.location_id = location_id

    def list_tabs(self, start: datetime, end: datetime, limit: int = 100):
        """GET /tabs paginado por offset/limit"""
        offset = 0
        all_tabs = []

        while True:
            params = {
                "locationId": self.location_id,
                "startDate": iso(start),
                "endDate": iso(end),
                "offset": offset,
                "limit": limit,
            }
            r = self.session.get(f"{BASE_URL}/tabs", params=params, timeout=60)
            r.raise_for_status()
            batch = r.json()  # array de simplifiedTab
            all_tabs.extend(batch)

            if len(batch) < limit:
                break

            offset += limit
            # rate limit: evita picos
            time.sleep(0.1)

        return all_tabs

    def get_tab(self, tab_id: str):
        """GET /tabs/{tabId} -> tab completo (incluye products, bills, etc.)"""
        r = self.session.get(f"{BASE_URL}/tabs/{tab_id}", timeout=60)
        r.raise_for_status()
        return r.json()

def bq_client(project_id: str) -> bigquery.Client:
    return bigquery.Client(project=project_id)

def get_last_end_ts(bq: bigquery.Client, table_state: str, location_id: str):
    q = f"""
    SELECT last_end_ts
    FROM `{table_state}`
    WHERE location_id = @location_id
    ORDER BY updated_at DESC
    LIMIT 1
    """
    job = bq.query(q, job_config=bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("location_id", "STRING", location_id)]
    ))
    rows = list(job.result())
    return rows[0]["last_end_ts"] if rows else None

def upsert_state(bq: bigquery.Client, table_state: str, location_id: str, last_end_ts: datetime):
    q = f"""
    MERGE `{table_state}` T
    USING (SELECT @location_id AS location_id, @last_end_ts AS last_end_ts, CURRENT_TIMESTAMP() AS updated_at) S
    ON T.location_id = S.location_id
    WHEN MATCHED THEN
      UPDATE SET last_end_ts = S.last_end_ts, updated_at = S.updated_at
    WHEN NOT MATCHED THEN
      INSERT (location_id, last_end_ts, updated_at) VALUES (S.location_id, S.last_end_ts, S.updated_at)
    """
    bq.query(q, job_config=bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("location_id", "STRING", location_id),
        bigquery.ScalarQueryParameter("last_end_ts", "TIMESTAMP", last_end_ts),
    ])).result()

def insert_log(bq: bigquery.Client, table_log: str, row: dict):
    errors = bq.insert_rows_json(table_log, [row])
    if errors:
        raise RuntimeError(f"Failed to insert log row: {errors}")

def load_raw_tabs(bq: bigquery.Client, table_raw: str, rows: list[dict]):
    if not rows:
        return
    job = bq.load_table_from_json(
        rows,
        table_raw,
        job_config=bigquery.LoadJobConfig(
            write_disposition="WRITE_APPEND",
            schema=[
                bigquery.SchemaField("ingested_at", "TIMESTAMP"),
                bigquery.SchemaField("location_id", "STRING"),
                bigquery.SchemaField("tab_id", "STRING"),
                bigquery.SchemaField("activation_time", "TIMESTAMP"),
                bigquery.SchemaField("close_time", "TIMESTAMP"),
                bigquery.SchemaField("cancel_time", "TIMESTAMP"),
                bigquery.SchemaField("payload_json", "STRING"),
            ],
        ),
    )
    job.result()

def parse_ts(value):
    if not value:
        return None
    # La API suele devolver ISO; dateutil lo parsea bien
    return dtparser.isoparse(value).astimezone(timezone.utc)

def main():
    token = os.environ["LASTAPP_TOKEN"]
    location_id = os.environ["LASTAPP_LOCATION_ID"]

    project_id = os.environ["BQ_PROJECT"]
    dataset = os.environ["BQ_DATASET"]

    table_state = f"{project_id}.{dataset}.lastapp_tabs_state"
    table_log   = f"{project_id}.{dataset}.lastapp_tabs_ingestion_log"
    table_raw   = f"{project_id}.{dataset}.lastapp_tabs_raw"

    run_id = str(uuid.uuid4())
    started_at = utc_now()

    bq = bq_client(project_id)
    api = LastAppClient(token=token, location_id=location_id)

    # 1) ventana incremental
    last_end = get_last_end_ts(bq, table_state, location_id)

    # Overlap para capturar tabs “tardías” / reintentos (ajústalo a gusto)
    overlap = timedelta(hours=2)

    if last_end is None:
        # primer arranque: por ejemplo, último día completo
        start_ts = (utc_now() - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        start_ts = (last_end - overlap).astimezone(timezone.utc)

    end_ts = utc_now()

    log_row = {
        "run_id": run_id,
        "location_id": location_id,
        "start_ts": start_ts.isoformat(),
        "end_ts": end_ts.isoformat(),
        "started_at": started_at.isoformat(),
        "finished_at": None,
        "status": "RUNNING",
        "tabs_listed": 0,
        "tabs_fetched": 0,
        "error_message": None,
    }
    insert_log(bq, table_log, log_row)

    try:
        # 2) listar tabs
        tabs = api.list_tabs(start_ts, end_ts, limit=100)
        tabs_listed = len(tabs)

        # 3) pedir detalle por tabId
        raw_rows = []
        fetched = 0

        for t in tabs:
            tab_id = t["id"]
            full = api.get_tab(tab_id)
            fetched += 1

            raw_rows.append({
                "ingested_at": utc_now().isoformat(),
                "location_id": location_id,
                "tab_id": tab_id,
                "activation_time": (parse_ts(full.get("activationTime")) or parse_ts(t.get("activationTime")) or None),
                "close_time": parse_ts(full.get("closeTime")),
                "cancel_time": parse_ts(full.get("cancelTime")),
                "payload_json": json.dumps(full, ensure_ascii=False),
            })

            # rate limit friendly (15 req/s): 0.08s ~ 12.5 req/s
            time.sleep(0.08)

        # 4) cargar a BQ
        load_raw_tabs(bq, table_raw, raw_rows)

        # 5) actualizar estado al final de la ventana (end_ts)
        upsert_state(bq, table_state, location_id, end_ts)

        finished_at = utc_now()
        # actualizar log: (simple insert de “final”, o si prefieres: tabla log con run_id único + MERGE)
        insert_log(bq, table_log, {
            "run_id": run_id,
            "location_id": location_id,
            "start_ts": start_ts.isoformat(),
            "end_ts": end_ts.isoformat(),
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "status": "SUCCESS",
            "tabs_listed": tabs_listed,
            "tabs_fetched": fetched,
            "error_message": None,
        })

    except Exception as e:
        finished_at = utc_now()
        insert_log(bq, table_log, {
            "run_id": run_id,
            "location_id": location_id,
            "start_ts": start_ts.isoformat(),
            "end_ts": end_ts.isoformat(),
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "status": "ERROR",
            "tabs_listed": log_row["tabs_listed"],
            "tabs_fetched": log_row["tabs_fetched"],
            "error_message": str(e)[:5000],
        })
        raise

if __name__ == "__main__":
    main()

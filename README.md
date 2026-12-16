# Battery identity CSV scheduler

Requires Python 3.10+ and a reachable MongoDB instance. Run one scheduler process per input folder.

## Setup (PowerShell)

```powershell
python -m pip install -r requirements.txt
$env:MONGO_URI = 'mongodb://localhost:27017/'
$env:MONGO_DATABASE = 'battery_passport'
python ingest.py --input ./input --backup ./backup
```

Use your authenticated MongoDB URI when authentication is enabled. The MongoDB user needs permission to insert into `draft_passports` and create indexes. Credentials are supplied through the environment and are not logged.

The scheduler polls immediately, then every 300 seconds. To change the interval:

```powershell
python ingest.py --interval-seconds 60
# Or set POLL_INTERVAL_SECONDS before running.
```

For a single demo run:

```powershell
python ingest.py --once --min-file-age-seconds 0
```

Copy `sample.csv` into the input folder to try it: the first row is valid, the second has an invalid country code. The sample is not automatically imported.

## Validation and processing

- Checks all eight required identity values. `manufacturing_site` is optional, including its column.
- Requires exact column names, enum values and assigned uppercase ISO 3166-1 alpha-2 country codes. Does not trim, change case or normalize values. UTF-8 CSV with an optional BOM is supported.
- Checks organisation/model/serial length limits and the model character pattern.
- Optional registered entity lookup: supply `--organisations registered_entities.txt`, with one exact organisation name per line. Without this file, registry membership cannot be checked.
- Unique MongoDB indexes enforce identifier uniqueness and `(battery_model, serial_number)` uniqueness within this collection, including across files and restarts. This cannot establish uniqueness in external systems. Identifiers may be UUIDs or composites; no UUID-only restriction is imposed.
- Inserts valid rows with a UTC BSON datetime `_ingested_at` and `_status: "Draft"`. Invalid and duplicate rows are logged with file name, physical ending line number and reason; subsequent rows continue.
- After successful processing, moves the entire original file, including rejected rows, to a unique name in backup. This move removes it from input. Logs rotate at 5 MB, keeping five backups.
- On parsing or database errors, retains the file in input for a later poll. Previously inserted rows are skipped on retry through unique indexes. Existing records are never updated. Existing database duplicates must be resolved before unique indexes can be created.
- Validation failures and duplicate rows are also sent as UTF-8 JSON to the Kafka dead letter queue. Each message retains the parsed CSV columns and adds `_file_name`, `_line_number`, `_error_log`, and a UTC `_error_timestamp`. A broker acknowledgement produces an INFO log. Malformed CSV that cannot be parsed into columns includes `_column_headers` and `_raw_csv`; undecodable files include `_raw_file_base64`.
- Configure Kafka with `--kafka-bootstrap-servers` and `--kafka-topic`, or `KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_TOPIC`. Defaults are `localhost:9092` and `battery_passports_dlq`. The script attempts to reconnect on later polls if no broker was available at startup. If Kafka delivery fails, ingestion continues and the original CSV remains available in backup after normal row processing. Malformed files remain in input and can generate another DLQ message on a later poll.
- Files younger than ten seconds are deferred. Producers should write a temporary file (for example `.part`) and rename it to `.csv` after closing it. The age check alone cannot guarantee an upload is complete; size and modification time checks detect ordinary changes during processing.

This implements CSV ingestion and database persistence as requested. Application stakeholder authentication is not implemented by a folder watcher; it relies on folder permissions and MongoDB credentials. Spreadsheet `.xlsx` files are outside this script's scope.

## Draft Passport REST API

`main.py` serves the draft records created by the scheduler. Its `.env` file, if used, belongs in this folder. Do not commit real credentials.

```powershell
python -m pip install -r requirements.txt
$env:MONGO_URI = 'mongodb://localhost:27017'
$env:DB_NAME = 'battery_passport'
$env:COLLECTION_NAME = 'draft_passports'
$env:PORT = '8000'
python main.py
```

For Atlas, set `MONGO_URI` to the complete `mongodb+srv://...` connection string copied from Atlas. The scheduler uses `MONGO_DATABASE`, while the API uses `DB_NAME`; set both to `battery_passport` if you override either. The API checks connectivity and creates the same unique indexes at startup. If the database is unavailable or existing records violate those indexes, startup fails, rather than serving a broken API.

In another PowerShell window:

```powershell
curl.exe http://127.0.0.1:8000/health
curl.exe 'http://127.0.0.1:8000/api/v1/passports?skip=0&limit=20'
curl.exe http://127.0.0.1:8000/api/v1/passports/ELX-NMC-78-SN-90210-A
curl.exe -X PUT http://127.0.0.1:8000/api/v1/passports/ELX-NMC-78-SN-90210-A -H 'Content-Type: application/json' -d '{"manufacturing_site":"Pune Plant-02"}'
curl.exe -X DELETE http://127.0.0.1:8000/api/v1/passports/ELX-NMC-78-SN-90210-A
```

List results include `items`, `total`, `skip`, and `limit`. The list is limited to 100 per page. Both the battery identifier and MongoDB ObjectId work for single-record routes. Only documents with `_status: "Draft"` are listed, read, updated or deleted. Updates reject unknown fields and null values, and MongoDB rejects duplicate identifiers or model/serial pairs with HTTP 409. Responses expose MongoDB `_id` as the string `id` and `_ingested_at` as `ingested_at`.

The requested wildcard CORS policy is enabled for frontend development. The API has no stakeholder authentication or role checks, so put it behind access controls before exposing it beyond a trusted demo environment. In particular, DELETE permanently removes a draft record.

## Verification

```powershell
python -m pip install -r requirements-dev.txt
python -m unittest discover -s . -p 'test_*.py' -v
```

Tests use an in-memory MongoDB stand-in; they do not connect to your database.

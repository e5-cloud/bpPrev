"""Poll a CSV inbox and insert validated battery identity records into MongoDB."""

import argparse
import base64
import csv
from datetime import datetime, timezone
import io
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
from pathlib import Path
import re
import shutil
import threading
import time
from uuid import uuid4


FIELDS = (
    "battery_category", "lifecycle_status", "responsible_organisation",
    "organisation_role", "manufacturing_country", "manufacturing_site",
    "battery_model", "serial_number", "unique_battery_identifier",
)
REQUIRED = set(FIELDS) - {"manufacturing_site"}
ENUMS = {
    "battery_category": {
        "Electric vehicle battery", "Industrial battery >2 kWh",
        "Light means of transport battery",
    },
    "lifecycle_status": {
        "Original", "Prepared for re-use", "Repurposed", "Remanufactured",
    },
    "organisation_role": {"Manufacturer", "Importer", "Authorised representative"},
}
# Assigned ISO 3166-1 alpha-2 codes; uppercase matching is intentional.
COUNTRIES = set("""
AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BL
BM BN BO BQ BR BS BT BV BW BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV
CW CX CY CZ DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI FJ FK FM FO FR GA GB GD
GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU ID IE IL IM
IN IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK
LR LS LT LU LV LY MA MC MD ME MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW
MX MY MZ NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF PG PH PK PL PM PN PR
PS PT PW PY QA RE RO RS RU RW SA SB SC SD SE SG SH SI SJ SK SL SM SN SO SR SS
ST SV SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR TT TV TW TZ UA UG UM US UY
UZ VA VC VE VG VI VN VU WF WS YE YT ZA ZM ZW
""".split())
LOG = logging.getLogger("battery_ingestion")


class CSVParseError(ValueError):
    """A CSV failure with enough source information to send to the DLQ."""

    def __init__(self, message, line_number, source_row):
        super().__init__(message)
        self.line_number = line_number
        self.source_row = source_row


def create_kafka_producer(bootstrap_servers):
    """Start a producer, or continue without Kafka when brokers are unavailable."""
    from kafka import KafkaProducer

    try:
        return KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            acks="all",
            api_version_auto_timeout_ms=2000,
            max_block_ms=3000,
        )
    except Exception as exc:
        LOG.warning("Kafka DLQ unavailable at %s (%s); ingestion will continue",
                    bootstrap_servers, type(exc).__name__)
        return None


def publish_dead_letter(producer, topic, row, file_name, line_number, error):
    """Publish one failed row, waiting for broker acknowledgement before logging success."""
    if producer is None:
        LOG.warning("file=%s line=%s DLQ skipped: Kafka unavailable", file_name, line_number)
        return False
    payload = dict(row)
    payload.update(
        _file_name=file_name,
        _line_number=line_number,
        _error_log=str(error),
        _error_timestamp=datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    )
    try:
        message = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        metadata = producer.send(topic, value=message).get(timeout=5)
        LOG.info("file=%s line=%s DLQ delivered topic=%s partition=%s offset=%s",
                 file_name, line_number, topic, metadata.partition, metadata.offset)
        return True
    except Exception as exc:
        LOG.warning("file=%s line=%s DLQ delivery failed (%s); ingestion will continue",
                    file_name, line_number, type(exc).__name__)
        return False


def unreadable_source(path):
    """Preserve bytes when a broken file cannot be decoded or parsed into columns."""
    try:
        return {"_raw_file_base64": base64.b64encode(path.read_bytes()).decode("ascii")}
    except OSError:
        return {"_raw_csv": ""}


def validate_row(row, organisations=None):
    """Return field errors. Values are checked exactly, without normalization."""
    errors = []
    for field in sorted(REQUIRED):
        if not row.get(field) or not row[field].strip():
            errors.append(f"{field}: required value is missing")
    for field, allowed in ENUMS.items():
        if row.get(field) and row[field] not in allowed:
            errors.append(f"{field}: must be exactly one of {sorted(allowed)}")
    country = row.get("manufacturing_country")
    if country and country not in COUNTRIES:
        errors.append("manufacturing_country: must be an assigned uppercase ISO alpha-2 code")
    for field, limit in (("responsible_organisation", 100), ("battery_model", 50),
                         ("serial_number", 50)):
        if len(row.get(field) or "") > limit:
            errors.append(f"{field}: exceeds {limit} characters")
    model = row.get("battery_model")
    if model and not re.fullmatch(r"[A-Za-z0-9_-]+", model):
        errors.append("battery_model: only ASCII letters, digits, hyphens and underscores allowed")
    organisation = row.get("responsible_organisation")
    if organisations is not None and organisation and organisation not in organisations:
        errors.append("responsible_organisation: does not match a registered entity name")
    return errors


def read_csv(path):
    """Parse before writing so a broken CSV cannot cause partial parsing inserts."""
    source = path.read_text(encoding="utf-8-sig")
    physical_lines = source.splitlines(keepends=True)
    reader = csv.DictReader(io.StringIO(source, newline=""), strict=True,
                            restkey="_extra_values")
    try:
        headers = reader.fieldnames
    except csv.Error as exc:
        raise CSVParseError(str(exc), reader.line_num or 1,
                            {"_raw_csv": physical_lines[0] if physical_lines else ""}) from exc
    if not headers:
        raise CSVParseError("CSV header is missing", 1, {"_raw_csv": source})
    if len(headers) != len(set(headers)):
        raise CSVParseError("CSV contains duplicate column headers", 1,
                            {"_column_headers": headers, "_raw_csv": physical_lines[0]})
    missing = REQUIRED - set(headers)
    extra = set(headers) - set(FIELDS)
    if missing or extra:
        raise CSVParseError(f"Invalid headers: missing={sorted(missing)}, unknown={sorted(extra)}",
                            1, {"_column_headers": headers, "_raw_csv": physical_lines[0]})
    rows = []
    while True:
        first_line = reader.line_num + 1
        try:
            row = next(reader)
        except StopIteration:
            break
        except csv.Error as exc:
            last_line = max(first_line, reader.line_num)
            raw = "".join(physical_lines[first_line - 1:last_line])
            raise CSVParseError(str(exc), first_line,
                                {"_column_headers": headers, "_raw_csv": raw}) from exc
        rows.append((reader.line_num, row))
    return rows


def process_file(path, backup, collection, organisations=None, producer=None,
                 kafka_topic="battery_passports_dlq"):
    from pymongo.errors import DuplicateKeyError, PyMongoError

    try:
        before = path.stat()
        rows = read_csv(path)
        after = path.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            LOG.warning("file=%s changed during reading; deferred", path.name)
            return
    except CSVParseError as exc:
        LOG.error("file=%s line=%s parsing failed; left in input: %s",
                  path.name, exc.line_number, exc)
        publish_dead_letter(producer, kafka_topic, exc.source_row,
                            path.name, exc.line_number, exc)
        return
    except Exception as exc:
        LOG.error("file=%s parsing failed; left in input: %s", path.name, exc)
        publish_dead_letter(producer, kafka_topic, unreadable_source(path), path.name, 0, exc)
        return

    inserted = invalid = duplicates = 0
    for line, row in rows:
        errors = validate_row(row, organisations)
        if "_extra_values" in row or any(value is None for value in row.values()):
            errors.append("row: number of values does not match the header")
        if errors:
            invalid += 1
            LOG.error("file=%s line=%s validation errors: %s", path.name, line, "; ".join(errors))
            publish_dead_letter(producer, kafka_topic, row, path.name, line, "; ".join(errors))
            continue
        document = {field: row.get(field, "") for field in FIELDS}
        document.update(_ingested_at=datetime.now(timezone.utc), _status="Draft")
        try:
            collection.insert_one(document)
            inserted += 1
        except DuplicateKeyError:
            duplicates += 1
            LOG.error("file=%s line=%s duplicate battery identifier or model/serial; skipped",
                      path.name, line)
            publish_dead_letter(producer, kafka_topic, row, path.name, line,
                                "duplicate battery identifier or model/serial")
        except PyMongoError as exc:
            # Retain the file for retry. Unique indexes protect rows already inserted.
            LOG.error("file=%s line=%s database write failed (%s); left in input for retry",
                      path.name, line, type(exc).__name__)
            return

    try:
        current = path.stat()
        if (current.st_size, current.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            LOG.warning("file=%s changed during processing; left in input", path.name)
            return
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        destination = backup / f"{path.stem}_{stamp}_{uuid4().hex}{path.suffix}"
        # move removes the source only after transferring it to the backup folder.
        shutil.move(str(path), str(destination))
        LOG.info("file=%s archived=%s inserted=%d invalid=%d duplicates=%d",
                 path.name, destination.name, inserted, invalid, duplicates)
    except OSError:
        LOG.exception("file=%s archive failed; inspect input and backup folders", path.name)


def poll_once(inbox, backup, collection, organisations=None, min_age=10,
              producer=None, kafka_topic="battery_passports_dlq"):
    for path in sorted(inbox.iterdir()):
        try:
            if path.is_symlink() or not path.is_file() or path.suffix.lower() != ".csv":
                continue
            if time.time() - path.stat().st_mtime < min_age:
                continue
            process_file(path, backup, collection, organisations, producer, kafka_topic)
        except OSError:
            LOG.exception("file=%s filesystem error; continuing", path.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("input"))
    parser.add_argument("--backup", type=Path, default=Path("backup"))
    parser.add_argument("--interval-seconds", type=float,
                        default=float(os.getenv("POLL_INTERVAL_SECONDS", "300")))
    parser.add_argument("--min-file-age-seconds", type=float, default=10)
    parser.add_argument("--database", default=os.getenv("MONGO_DATABASE", "battery_passport"))
    parser.add_argument("--log", type=Path, default=Path("logs/ingestion.log"))
    parser.add_argument("--organisations", type=Path,
                        help="UTF-8 file with one exact registered organisation name per line")
    parser.add_argument("--kafka-bootstrap-servers",
                        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--kafka-topic", default=os.getenv("KAFKA_TOPIC", "battery_passports_dlq"))
    parser.add_argument("--once", action="store_true", help="Poll once, then exit")
    args = parser.parse_args()
    if not math.isfinite(args.interval_seconds) or args.interval_seconds <= 0:
        parser.error("--interval-seconds must be a finite positive number")
    if not math.isfinite(args.min_file_age_seconds) or args.min_file_age_seconds < 0:
        parser.error("--min-file-age-seconds must be a finite nonnegative number")
    if not args.kafka_bootstrap_servers.strip() or not args.kafka_topic.strip():
        parser.error("Kafka bootstrap servers and topic must not be blank")
    inbox, backup = args.input.resolve(), args.backup.resolve()
    if inbox == backup or inbox in backup.parents or backup in inbox.parents:
        parser.error("input and backup must be separate, non-nested folders")
    uri = os.getenv("MONGO_URI")
    if not uri:
        parser.error("Set the MONGO_URI environment variable")
    for folder in (inbox, backup, args.log.parent):
        folder.mkdir(parents=True, exist_ok=True)
    handler = RotatingFileHandler(args.log, maxBytes=5_000_000, backupCount=5, encoding="utf-8")
    logging.basicConfig(level=logging.INFO, handlers=[handler, logging.StreamHandler()],
                        format="%(asctime)s %(levelname)s %(message)s")
    organisations = None
    if args.organisations:
        organisations = set(args.organisations.read_text(encoding="utf-8-sig").splitlines()) - {""}

    producer = create_kafka_producer(args.kafka_bootstrap_servers)

    from pymongo import MongoClient, WriteConcern
    from pymongo.errors import ConfigurationError, PyMongoError

    stop = threading.Event()
    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=10000, timeoutMS=20000)
    except ConfigurationError as exc:
        LOG.error("Invalid MONGO_URI or Atlas hostname: %s", exc)
        parser.exit(2, "Check MONGO_URI and copy the complete connection string from Atlas.\n")
    try:
        collection = client[args.database].get_collection(
            "draft_passports", write_concern=WriteConcern(w="majority"))
        first_poll = True
        while not stop.is_set():
            started = time.monotonic()
            if not first_poll and producer is None:
                producer = create_kafka_producer(args.kafka_bootstrap_servers)
            first_poll = False
            try:
                client.admin.command("ping")
                collection.create_index("unique_battery_identifier", unique=True)
                collection.create_index([("battery_model", 1), ("serial_number", 1)], unique=True)
                poll_once(inbox, backup, collection, organisations, args.min_file_age_seconds,
                          producer, args.kafka_topic)
            except (PyMongoError, OSError) as exc:
                LOG.error("Poll failed (%s); input files retained", type(exc).__name__)
            if args.once:
                break
            stop.wait(max(0, args.interval_seconds - (time.monotonic() - started)))
    except KeyboardInterrupt:
        LOG.info("Scheduler stopped")
    finally:
        client.close()
        if producer is not None:
            try:
                producer.close(timeout=5)
            except Exception as exc:
                LOG.warning("Kafka producer close failed (%s)", type(exc).__name__)


if __name__ == "__main__":
    main()

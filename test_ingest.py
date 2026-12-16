import csv
import json
from pathlib import Path
import tempfile
import unittest

from pymongo.errors import AutoReconnect, DuplicateKeyError
import ingest


def valid_row():
    return dict(zip(ingest.FIELDS, [
        "Electric vehicle battery", "Original", "Tesla GmbH", "Manufacturer", "IN",
        "Pune Plant-01", "ELX-NMC-78", "SN-90210-A", "ELX-NMC-78-SN-90210-A",
    ]))


class Collection:
    def __init__(self):
        self.rows = []
        self.fail_after = None

    def insert_one(self, row):
        if self.fail_after is not None and len(self.rows) >= self.fail_after:
            raise AutoReconnect("simulated outage")
        for previous in self.rows:
            if (previous["unique_battery_identifier"] == row["unique_battery_identifier"] or
                (previous["battery_model"], previous["serial_number"]) ==
                    (row["battery_model"], row["serial_number"])):
                raise DuplicateKeyError("duplicate")
        self.rows.append(row)


class Delivered:
    partition = 0
    offset = 12


class DeliveryFuture:
    def __init__(self, fail=False):
        self.fail = fail

    def get(self, timeout):
        if self.fail:
            raise TimeoutError("Kafka unavailable")
        return Delivered()


class Producer:
    def __init__(self, fail=False):
        self.messages = []
        self.fail = fail

    def send(self, topic, value):
        self.messages.append((topic, value))
        return DeliveryFuture(self.fail)


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.backup = self.root / "backup"
        self.backup.mkdir()
        self.path = self.root / "test.csv"
        self.collection = Collection()

    def write_rows(self, rows):
        with self.path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=ingest.FIELDS)
            writer.writeheader()
            writer.writerows(rows)

    def test_valid_and_invalid_then_archive(self):
        bad = {**valid_row(), "manufacturing_country": "India"}
        self.write_rows([valid_row(), bad, {**valid_row(), "serial_number": ""}])
        with self.assertLogs(ingest.LOG, level="ERROR") as logs:
            ingest.process_file(self.path, self.backup, self.collection)
        self.assertEqual(len(logs.output), 2)
        self.assertEqual(len(self.collection.rows), 1)
        saved = self.collection.rows[0]
        self.assertEqual(saved["_status"], "Draft")
        self.assertIsNotNone(saved["_ingested_at"].tzinfo)
        self.assertFalse(self.path.exists())
        self.assertEqual(len(list(self.backup.glob("*.csv"))), 1)

    def test_strict_validation(self):
        self.assertEqual(ingest.validate_row(valid_row()), [])
        for field, value in [
            ("manufacturing_country", "in"), ("manufacturing_country", "ZZ"),
            ("organisation_role", "manufacturer"), ("lifecycle_status", "Original "),
            ("battery_category", "EV"), ("battery_model", "bad model"),
            ("serial_number", "x" * 51), ("responsible_organisation", "x" * 101),
            ("unique_battery_identifier", " "),
        ]:
            with self.subTest(field=field, value=value):
                self.assertTrue(ingest.validate_row({**valid_row(), field: value}))
        self.assertTrue(ingest.validate_row(valid_row(), {"Different company"}))
        self.assertEqual(len(ingest.COUNTRIES), 249)

    def test_database_failure_retains_file_and_retry_skips_duplicates(self):
        second = {**valid_row(), "serial_number": "SN-2", "unique_battery_identifier": "id-2"}
        self.write_rows([valid_row(), second])
        self.collection.fail_after = 1
        with self.assertLogs(ingest.LOG, level="ERROR"):
            ingest.process_file(self.path, self.backup, self.collection)
        self.assertTrue(self.path.exists())
        self.collection.fail_after = None
        with self.assertLogs(ingest.LOG, level="ERROR"):
            ingest.process_file(self.path, self.backup, self.collection)
        self.assertEqual(len(self.collection.rows), 2)
        self.assertFalse(self.path.exists())

    def test_malformed_csv_retained_without_inserts(self):
        self.path.write_text('battery_category,battery_category\n"unclosed', encoding="utf-8")
        with self.assertLogs(ingest.LOG, level="ERROR"):
            ingest.process_file(self.path, self.backup, self.collection)
        self.assertTrue(self.path.exists())
        self.assertEqual(self.collection.rows, [])

    def test_incorrect_row_width_rejected(self):
        self.write_rows([valid_row()])
        with self.path.open("a", encoding="utf-8") as stream:
            stream.write("too,few,values\n")
        with self.assertLogs(ingest.LOG, level="ERROR"):
            ingest.process_file(self.path, self.backup, self.collection)
        self.assertEqual(len(self.collection.rows), 1)

    def test_new_files_deferred(self):
        self.write_rows([valid_row()])
        ingest.poll_once(self.root, self.backup, self.collection, min_age=3600)
        self.assertEqual(self.collection.rows, [])
        self.assertTrue(self.path.exists())

    def test_invalid_and_duplicate_rows_go_to_dlq_with_source_fields(self):
        invalid = {**valid_row(), "manufacturing_country": "India"}
        self.write_rows([valid_row(), invalid, valid_row()])
        producer = Producer()
        with self.assertLogs(ingest.LOG, level="INFO") as logs:
            ingest.process_file(self.path, self.backup, self.collection,
                                producer=producer, kafka_topic="battery_passports_dlq")
        self.assertEqual(len(producer.messages), 2)
        self.assertEqual(len(self.collection.rows), 1)
        self.assertEqual(sum("DLQ delivered" in message for message in logs.output), 2)
        payload = json.loads(producer.messages[0][1].decode("utf-8"))
        self.assertEqual(payload["manufacturing_country"], "India")
        self.assertEqual(payload["_file_name"], "test.csv")
        self.assertEqual(payload["_line_number"], 3)
        self.assertIn("manufacturing_country", payload["_error_log"])
        self.assertRegex(payload["_error_timestamp"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
        duplicate = json.loads(producer.messages[1][1].decode("utf-8"))
        self.assertEqual(duplicate["serial_number"], valid_row()["serial_number"])
        self.assertIn("duplicate", duplicate["_error_log"])

    def test_broken_csv_publishes_raw_source_and_retains_file(self):
        self.write_rows([valid_row()])
        with self.path.open("a", encoding="utf-8") as stream:
            stream.write('"unclosed')
        producer = Producer()
        with self.assertLogs(ingest.LOG, level="ERROR"):
            ingest.process_file(self.path, self.backup, self.collection, producer=producer)
        self.assertEqual(len(producer.messages), 1)
        payload = json.loads(producer.messages[0][1].decode("utf-8"))
        self.assertEqual(payload["_raw_csv"], '"unclosed')
        self.assertEqual(payload["_line_number"], 3)
        self.assertEqual(payload["_column_headers"], list(ingest.FIELDS))
        self.assertEqual(self.collection.rows, [])
        self.assertTrue(self.path.exists())

    def test_kafka_failure_does_not_stop_ingestion(self):
        invalid = {**valid_row(), "manufacturing_country": "India"}
        self.write_rows([invalid, valid_row()])
        producer = Producer(fail=True)
        with self.assertLogs(ingest.LOG, level="WARNING"):
            ingest.process_file(self.path, self.backup, self.collection, producer=producer)
        self.assertEqual(len(self.collection.rows), 1)
        self.assertFalse(self.path.exists())


if __name__ == "__main__":
    unittest.main()

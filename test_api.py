"""HTTP route tests using an in-memory collection; no MongoDB server needed."""

from copy import deepcopy
from datetime import datetime, timezone
import unittest

from bson import ObjectId
from fastapi.testclient import TestClient
from pymongo.errors import DuplicateKeyError

from main import app, get_collection


class Cursor:
    def __init__(self, rows):
        self.rows = rows

    def sort(self, _fields):
        return self

    def skip(self, amount):
        self.rows = self.rows[amount:]
        return self

    def limit(self, amount):
        self.rows = self.rows[:amount]
        return self

    async def to_list(self, length):
        return deepcopy(self.rows[:length])


class Collection:
    def __init__(self, rows):
        self.rows = rows

    @staticmethod
    def matches(row, query):
        return all(
            any(Collection.matches(row, option) for option in value)
            if key == "$or" else row.get(key) == value
            for key, value in query.items()
        )

    async def count_documents(self, query):
        return len([row for row in self.rows if self.matches(row, query)])

    def find(self, query):
        return Cursor([row for row in self.rows if self.matches(row, query)])

    async def find_one(self, query):
        return next((deepcopy(row) for row in self.rows if self.matches(row, query)), None)

    async def find_one_and_update(self, query, update, return_document):
        for row in self.rows:
            if self.matches(row, query):
                if update["$set"].get("unique_battery_identifier") == "taken":
                    raise DuplicateKeyError("duplicate")
                row.update(update["$set"])
                return deepcopy(row)
        return None

    async def find_one_and_delete(self, query):
        for index, row in enumerate(self.rows):
            if self.matches(row, query):
                return self.rows.pop(index)
        return None


class Admin:
    async def command(self, name):
        assert name == "ping"
        return {"ok": 1}


class MongoClient:
    admin = Admin()


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.identifier = str(ObjectId())
        row = {
            "_id": ObjectId(), "_status": "Draft",
            "_ingested_at": datetime.now(timezone.utc),
            "battery_category": "Electric vehicle battery",
            "lifecycle_status": "Original",
            "responsible_organisation": "Tesla GmbH",
            "organisation_role": "Manufacturer",
            "manufacturing_country": "IN",
            "manufacturing_site": "Pune Plant-01",
            "battery_model": "ELX-NMC-78",
            "serial_number": "SN-90210-A",
            "unique_battery_identifier": self.identifier,
        }
        self.collection = Collection([row])
        app.dependency_overrides[get_collection] = lambda: self.collection
        app.state.mongo_client = MongoClient()
        self.addCleanup(app.dependency_overrides.clear)
        self.client = TestClient(app)
        self.addCleanup(self.client.close)

    def test_health_list_lookup_and_serialization(self):
        self.assertEqual(self.client.get("/health").json()["database"], "connected")
        response = self.client.get("/api/v1/passports?skip=0&limit=20&battery_category=Electric%20vehicle%20battery")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["total"], 1)
        item = response.json()["items"][0]
        self.assertEqual(item["id"], str(self.collection.rows[0]["_id"]))
        self.assertNotIn("_id", item)
        self.assertEqual(self.client.get(f"/api/v1/passports/{self.identifier}").status_code, 200)
        self.assertEqual(self.client.get(f"/api/v1/passports/{item['id']}").status_code, 200)
        self.assertEqual(self.client.get("/api/v1/passports/missing").status_code, 404)
        self.assertEqual(self.client.get("/api/v1/passports?limit=101").status_code, 422)

    def test_update_validation_duplicate_and_delete(self):
        url = f"/api/v1/passports/{self.identifier}"
        self.assertEqual(self.client.put(url, json={"manufacturing_country": "India"}).status_code, 422)
        self.assertEqual(self.client.put(url, json={"serial_number": None}).status_code, 422)
        self.assertEqual(self.client.put(url, json={"_status": "Published"}).status_code, 422)
        self.assertEqual(self.client.put(url, json={"unique_battery_identifier": "taken"}).status_code, 409)
        updated = self.client.put(url, json={"manufacturing_site": "Pune Plant-02"})
        self.assertEqual(updated.status_code, 200)
        self.assertEqual(updated.json()["manufacturing_site"], "Pune Plant-02")
        self.assertEqual(self.client.delete(url).status_code, 200)
        self.assertEqual(self.client.delete(url).status_code, 404)


if __name__ == "__main__":
    unittest.main()

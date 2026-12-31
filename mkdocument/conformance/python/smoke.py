#!/usr/bin/env python3
"""Python driver smoke test for mkdocumentd (task M5-14).

Setup: pip install -r conformance/python/requirements.txt
Run:   MONGODB_URI=mongodb://127.0.0.1:27017/ python3 conformance/python/smoke.py

Covers: connect/handshake, CRUD, indexes (unique enforcement), aggregation,
batched cursor (getMore).
"""
import os
import sys

from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError


def main():
    uri = os.environ.get("MONGODB_URI", "mongodb://127.0.0.1:27017/")
    db_name = os.environ.get("MONGODB_DB", "conformance_py")
    client = MongoClient(uri, serverSelectionTimeoutMS=8000)
    try:
        admin = client["admin"]
        assert admin.command("ping")["ok"] == 1
        hello = admin.command("hello")
        assert hello["ok"] == 1 and hello["isWritablePrimary"] is True
        assert "topologyVersion" in hello
        build = admin.command("buildInfo")
        assert "version" in build
        params = admin.command("getParameter", 1, featureCompatibilityVersion=1, maxSessions=1)
        assert "featureCompatibilityVersion" in params and "maxSessions" in params
        assert admin.command("serverStatus")["ok"] == 1

        db = client[db_name]
        coll = db["orders"]
        coll.drop()
        docs = [
            {"_id": i, "sku": f"SKU-{i:04d}", "status": f"s{i % 5}", "total": i * 3}
            for i in range(120)
        ]
        coll.insert_many(docs)
        one = coll.find_one({"_id": 7})
        assert one and one["sku"] == "SKU-0007" and one["total"] == 21
        res = coll.update_one({"_id": 7}, {"$set": {"status": "shipped"}})
        assert res.modified_count == 1
        res = coll.delete_one({"_id": 8})
        assert res.deleted_count == 1
        assert coll.count_documents({}) == 119

        # Batched cursor uses getMore across multiple batches.
        found = list(coll.find({}, batch_size=50).sort("_id", 1))
        assert len(found) == 119
        assert all(found[i - 1]["_id"] < found[i]["_id"] for i in range(1, len(found)))

        agg = list(coll.aggregate([
            {"$group": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$total"}}},
            {"$sort": {"_id": 1}},
        ]))
        assert sum(row["n"] for row in agg) == 119

        idx = coll.create_index([("sku", 1)], name="sku_1", unique=True)
        assert idx == "sku_1"
        assert any(ix["name"] == "sku_1" for ix in coll.list_indexes())
        try:
            coll.insert_one({"_id": 9999, "sku": "SKU-0007", "status": "dup"})
            raise AssertionError("unique index accepted duplicate sku")
        except DuplicateKeyError:
            pass
        coll.drop_index("sku_1")
        coll.drop()
        print("python driver smoke: OK")
    finally:
        client.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print("python driver smoke failed:", exc, file=sys.stderr)
        sys.exit(1)

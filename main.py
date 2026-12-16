"""REST API for draft battery passports."""

from contextlib import asynccontextmanager
import logging
import os

from bson import ObjectId
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError

from schemas import PassportPage, PassportResponse, PassportUpdate
from ingest import FIELDS


load_dotenv()
LOGGER = logging.getLogger("battery_api")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.getenv("DB_NAME", "battery_passport")
COLLECTION_NAME = os.getenv("COLLECTION_NAME", "draft_passports")
PORT = int(os.getenv("PORT", "8000"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        await client.admin.command("ping")
        collection = client[DB_NAME][COLLECTION_NAME]
        # Enforce the same uniqueness rules as the CSV ingestion scheduler.
        await collection.create_index("unique_battery_identifier", unique=True)
        await collection.create_index([("battery_model", 1), ("serial_number", 1)], unique=True)
        app.state.mongo_client = client
        app.state.collection = collection
        yield
    finally:
        client.close()


app = FastAPI(title="Battery Passport Draft API", version="1.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(PyMongoError)
async def mongo_error_handler(_request: Request, exc: PyMongoError):
    LOGGER.exception("MongoDB operation failed", exc_info=exc)
    return JSONResponse(status_code=503, content={"detail": "Database unavailable"})


def get_collection(request: Request) -> AsyncIOMotorCollection:
    return request.app.state.collection


def selector(identifier: str) -> dict:
    options = [{"unique_battery_identifier": identifier}]
    if ObjectId.is_valid(identifier):
        options.append({"_id": ObjectId(identifier)})
    return {"_status": "Draft", "$or": options}


def serialize(document: dict) -> PassportResponse:
    return PassportResponse.model_validate({
        **{field: document.get(field, "") for field in FIELDS},
        "id": str(document["_id"]),
        "status": document["_status"],
        "ingested_at": document["_ingested_at"],
    })


@app.get("/health")
async def health(request: Request):
    try:
        await request.app.state.mongo_client.admin.command("ping")
    except PyMongoError:
        return JSONResponse(status_code=503, content={"status": "unhealthy", "database": "disconnected"})
    return {"status": "ok", "database": "connected"}


@app.get("/api/v1/passports", response_model=PassportPage)
async def list_passports(
    skip: int = Query(0, ge=0),
    limit: int = Query(20, ge=1, le=100),
    battery_category: str | None = None,
    responsible_organisation: str | None = None,
    collection: AsyncIOMotorCollection = Depends(get_collection),
):
    query = {"_status": "Draft"}
    if battery_category is not None:
        query["battery_category"] = battery_category
    if responsible_organisation is not None:
        query["responsible_organisation"] = responsible_organisation
    total = await collection.count_documents(query)
    cursor = collection.find(query).sort([("_ingested_at", -1), ("_id", -1)]).skip(skip).limit(limit)
    items = [serialize(document) for document in await cursor.to_list(length=limit)]
    return PassportPage(items=items, total=total, skip=skip, limit=limit)


@app.get("/api/v1/passports/{identifier}", response_model=PassportResponse)
async def get_passport(identifier: str, collection: AsyncIOMotorCollection = Depends(get_collection)):
    document = await collection.find_one(selector(identifier))
    if document is None:
        raise HTTPException(status_code=404, detail="Draft passport not found")
    return serialize(document)


@app.put("/api/v1/passports/{identifier}", response_model=PassportResponse)
async def update_passport(
    identifier: str,
    update: PassportUpdate,
    collection: AsyncIOMotorCollection = Depends(get_collection),
):
    try:
        changes = update.changes()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if not changes:
        raise HTTPException(status_code=422, detail="Supply at least one identity field")
    try:
        document = await collection.find_one_and_update(
            selector(identifier), {"$set": changes}, return_document=ReturnDocument.AFTER
        )
    except DuplicateKeyError as exc:
        raise HTTPException(status_code=409, detail="Identifier or model/serial already exists") from exc
    if document is None:
        raise HTTPException(status_code=404, detail="Draft passport not found")
    return serialize(document)


@app.delete("/api/v1/passports/{identifier}")
async def delete_passport(identifier: str, collection: AsyncIOMotorCollection = Depends(get_collection)):
    document = await collection.find_one_and_delete(selector(identifier))
    if document is None:
        raise HTTPException(status_code=404, detail="Draft passport not found")
    return {"message": "Draft passport deleted"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="127.0.0.1", port=PORT)

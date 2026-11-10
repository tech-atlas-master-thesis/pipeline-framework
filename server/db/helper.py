import asyncio
import logging
import os
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

import gridfs
from bson import ObjectId
from pymongo import AsyncMongoClient


@dataclass
class Lookup:
    from_field: str
    local_field: str
    foreign_field: str
    as_field: str

    def serialize(self):
        return {
            "$lookup": {
                "from": self.from_field,
                "localField": self.local_field,
                "foreignField": self.foreign_field,
                "as": self.as_field,
            }
        }


@dataclass
class DatabaseLogin:
    database_name: str
    username: str
    password: str


def get_pipeline_db_client():
    return _get_pipeline_client(
        os.environ.get("MONGO_URL"),
        DatabaseLogin(os.environ.get("DB_PIPE_NAME"), os.environ.get("DB_PIPE_USER"), os.environ.get("DB_PIPE_PASS")),
    )


def get_raw_db_client():
    return _get_pipeline_client(
        os.environ.get("MONGO_URL"),
        DatabaseLogin(os.environ.get("DB_RAW_NAME"), os.environ.get("DB_RAW_USER"), os.environ.get("DB_RAW_PASS")),
    )


def get_fe_db_client():
    return _get_pipeline_client(
        os.environ.get("MONGO_URL"),
        DatabaseLogin(
            os.environ.get("DB_FE_DATABASE"), os.environ.get("DB_FE_RW_USER"), os.environ.get("DB_FE_RW_PASS")
        ),
    )


def get_registry_db_client():
    return _get_pipeline_client(
        os.environ.get("MONGO_URL"),
        DatabaseLogin(
            os.environ.get("DB_REGISTRY_NAME"),
            os.environ.get("DB_REGISTRY_USER"),
            os.environ.get("DB_REGISTRY_PASS"),
        ),
    )


def get_cache_db_client():
    return _get_pipeline_client(
        os.environ.get("MONGO_URL"),
        DatabaseLogin(
            os.environ.get("DB_CACHE_NAME"), os.environ.get("DB_CACHE_USER"), os.environ.get("DB_CACHE_PASS")
        ),
    )


async def get_file_from_db(file_id: ObjectId):
    file_db = gridfs.AsyncGridFS(get_raw_db_client())
    file = await file_db.get(file_id)
    if not file:
        raise FileNotFoundError(f'No file with id "{file_id}" found')
    return file


@dataclass
class _SharedClient:
    client: AsyncMongoClient
    # The loop the client is used on. None until it is first handed out inside a running loop.
    loop: Optional[asyncio.AbstractEventLoop]


# One client per database login for the whole process. A client owns a connection pool and its
# monitoring tasks, so building one per call left hundreds of idle connections open on the server.
_clients: Dict[Tuple[Optional[str], Optional[str], Optional[str], Optional[str]], _SharedClient] = {}


def _running_loop() -> Optional[asyncio.AbstractEventLoop]:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _get_pipeline_client(mongo_db_url: str, login: DatabaseLogin):
    key = (mongo_db_url, login.database_name, login.username, login.password)
    loop = _running_loop()
    shared = _clients.get(key)

    # AsyncMongoClient is bound to the first loop it is used on. A different running loop (a
    # test, a second asyncio.run) needs its own client; the stale one cannot be closed from here.
    if shared is not None and loop is not None and shared.loop is not None and shared.loop is not loop:
        shared = None

    if shared is None:
        logging.debug(
            f'Connecting to MongoDB database: {mongo_db_url} ({login.database_name}) login: {login.username}:{"******" if login.password else "<missing>"}'
        )
        shared = _SharedClient(
            AsyncMongoClient(
                f"mongodb://{login.username}:{login.password}@{mongo_db_url}/{login.database_name}?authSource={login.database_name}"
            ),
            loop,
        )
        _clients[key] = shared
    elif shared.loop is None:
        shared.loop = loop

    return shared.client[login.database_name]


async def close_db_clients() -> None:
    """Close the shared clients that belong to the running loop. Call once, on shutdown."""
    loop = asyncio.get_running_loop()
    for key, shared in list(_clients.items()):
        if shared.loop is None or shared.loop is loop:
            del _clients[key]
            await shared.client.close()

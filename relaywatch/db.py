import os
from contextlib import asynccontextmanager

from fastapi import FastAPI
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool


def database_url() -> str:
    return os.environ["DATABASE_URL"]


def database_pool(min_size: int = 1) -> ConnectionPool:
    return ConnectionPool(
        database_url(),
        min_size=min_size,
        max_size=8,
        max_idle=30,
        open=False,
        kwargs={"row_factory": dict_row, "connect_timeout": 5},
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = database_pool()
    pool.open(wait=True)
    app.state.pool = pool
    try:
        yield
    finally:
        pool.close()

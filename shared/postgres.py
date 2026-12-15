import os

import psycopg
from psycopg.rows import dict_row


async def connect():
    return await psycopg.AsyncConnection.connect(
        host=os.environ.get("PG_HOST", "postgres"),
        port=os.environ.get("PG_PORT", "5432"),
        dbname=os.environ.get("PG_DB", "capstone"),
        user="agent_app",
        password=os.environ["APP_DB_PASSWORD"],
        row_factory=dict_row,
        connect_timeout=5,
        options="-c statement_timeout=10000 -c lock_timeout=5000",
    )

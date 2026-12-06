from psycopg.conninfo import make_conninfo
from psycopg_pool import ConnectionPool

from common.config import load_database_settings


def create_connection_pool() -> ConnectionPool:
    settings = load_database_settings()

    conninfo = make_conninfo(
        host=settings.host,
        port=settings.port,
        dbname=settings.name,
        user=settings.user,
        password=settings.password,
    )

    pool = ConnectionPool(
        conninfo=conninfo,
        min_size=1,
        max_size=5,
        timeout=10,
        open=False,
    )

    pool.open(wait=True)
    return pool
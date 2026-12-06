from pathlib import Path

from common.db import create_connection_pool


def main() -> None:
    schema_path = Path(__file__).resolve().parent.parent / "database" / "schema.sql"

    if not schema_path.exists():
        raise FileNotFoundError(f"Database schema not found: {schema_path}")

    schema = schema_path.read_text(encoding="utf-8")

    pool = create_connection_pool()

    try:
        with pool.connection() as conn:
            conn.execute(schema)
            conn.commit()

        print("Database schema applied successfully.")

        with pool.connection() as conn:
            rows = conn.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_type = 'BASE TABLE'
                ORDER BY table_name
                """
            ).fetchall()

        print("Verified tables:")
        for row in rows:
            print(f" - {row[0]}")

    finally:
        pool.close()


if __name__ == "__main__":
    main()
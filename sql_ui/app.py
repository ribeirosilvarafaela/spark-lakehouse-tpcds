import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from time import monotonic
from typing import Any

HOST = "0.0.0.0"
PORT = 8090
MAX_QUERY_BYTES = 64 * 1024
MAX_ROWS = 200
READ_ONLY_SQL = re.compile(r"^\s*(SELECT|SHOW|DESC(?:RIBE)?|EXPLAIN)\b", re.IGNORECASE)
INDEX = (Path(__file__).parent / "index.html").read_bytes()

spark: Any = None
query_lock = Lock()


def validate_query(statement: str) -> str:
    statement = statement.strip().removesuffix(";").strip()
    if not statement:
        raise ValueError("Digite uma consulta SQL.")
    if not READ_ONLY_SQL.match(statement):
        raise ValueError("Somente SELECT, SHOW, DESCRIBE e EXPLAIN são permitidos.")
    return statement


def run_query(statement: str) -> dict[str, Any]:
    started = monotonic()
    with query_lock:
        result = spark.sql(validate_query(statement))
        rows = result.limit(MAX_ROWS + 1).collect()

    return {
        "columns": result.columns,
        "rows": [list(row) for row in rows[:MAX_ROWS]],
        "truncated": len(rows) > MAX_ROWS,
        "elapsed_seconds": round(monotonic() - started, 2),
    }


class SqlHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/health":
            self.send_json({"status": "ok"})
            return
        if self.path != "/":
            self.send_error(404)
            return

        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(INDEX)))
        self.end_headers()
        self.wfile.write(INDEX)

    def do_POST(self) -> None:
        if self.path != "/query":
            self.send_error(404)
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length > MAX_QUERY_BYTES:
                raise ValueError("Consulta muito grande.")
            payload = json.loads(self.rfile.read(length))
            self.send_json(run_query(payload.get("query", "")))
        except (ValueError, json.JSONDecodeError) as error:
            self.send_json({"error": str(error)}, 400)
        except Exception as error:
            self.send_json({"error": str(error)}, 500)

    def send_json(self, payload: dict[str, Any], status: int = 200) -> None:
        body = json.dumps(payload, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        return


def main() -> None:
    global spark
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("lakehouse-sql-ui").getOrCreate()
    ThreadingHTTPServer((HOST, PORT), SqlHandler).serve_forever()


if __name__ == "__main__":
    main()

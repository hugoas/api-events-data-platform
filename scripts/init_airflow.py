"""Migrate the Airflow database and create the local admin if absent."""

import json
import os
import subprocess
import sys
from urllib.parse import quote


def database_url() -> str:
    """Supply the SQLAlchemy URL to Airflow's captured configuration command."""
    password = quote(os.environ["POSTGRES_PASSWORD"], safe="")
    return f"postgresql+psycopg2://airflow:{password}@postgres:5432/airflow"


def initialize() -> None:
    """Run the migrations and provision an admin on the first startup."""
    subprocess.run(["airflow", "db", "migrate"], check=True)
    username = os.environ["AIRFLOW_ADMIN_USERNAME"]
    result = subprocess.run(
        ["airflow", "users", "list", "--output", "json"],
        check=True, capture_output=True, text=True,
    )
    if any(user["username"] == username for user in json.loads(result.stdout)):
        return
    result = subprocess.run([
        "airflow", "users", "create", "--username", username,
        "--password", os.environ["AIRFLOW_ADMIN_PASSWORD"],
        "--firstname", "Local", "--lastname", "Admin",
        "--role", "Admin", "--email", "admin@example.invalid",
    ], capture_output=True)
    if result.returncode:
        raise SystemExit("Airflow admin provisioning failed")


if __name__ == "__main__":
    if sys.argv[1:] == ["database-url"]:
        sys.stdout.write(database_url())
    elif not sys.argv[1:]:
        initialize()
    else:
        raise SystemExit("Unknown init command")

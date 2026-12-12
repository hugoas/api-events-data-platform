"""Generate local Compose credentials without printing them."""

import base64
import secrets
from pathlib import Path


def main() -> None:
    """Create the environment file once without replacing existing settings."""
    values = {
        "POSTGRES_PASSWORD": secrets.token_hex(24),
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_urlsafe(24),
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii"),
        "AIRFLOW_WEB_SECRET_KEY": secrets.token_hex(32),
    }
    template = Path(".env.example").read_text(encoding="utf-8")
    try:
        with Path(".env").open("x", encoding="utf-8") as output:
            for key, value in values.items():
                template = template.replace(f"{key}=\n", f"{key}={value}\n")
            output.write(template)
    except FileExistsError:
        raise SystemExit(".env already exists. Keep it or update it manually.") from None
    print("Created .env")


if __name__ == "__main__":
    main()

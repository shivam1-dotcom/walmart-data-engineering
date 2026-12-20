"""Create local Compose secrets exactly once, without printing them or touching the source."""

import base64
import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def create_private(path: Path, content: str) -> None:
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return
    with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(content)


def prepare(root: Path) -> None:
    local = root / ".local"
    local.mkdir(exist_ok=True)
    (local / "bronze").mkdir(exist_ok=True)
    config = {
        "AIRFLOW_DB_PASSWORD": secrets.token_hex(24),
        "AIRFLOW_JWT_SECRET": secrets.token_hex(32),
        "AIRFLOW_API_SECRET": secrets.token_hex(32),
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
    }
    create_private(local / "airflow.env", "".join(f"{k}={v}\n" for k, v in config.items()))
    template = root / "airflow" / "include" / "runtime.env.example"
    create_private(root / "airflow" / ".env", template.read_text(encoding="utf-8"))


if __name__ == "__main__":
    prepare(ROOT)
    print(
        "Local settings ready. Validate with docker compose --env-file .local/airflow.env config -q"
    )

"""Start an isolated, loopback-only PostgreSQL instance on Windows for the portfolio."""

import argparse
import hashlib
import os
import re
import secrets
import shutil
import subprocess
import sys
from pathlib import Path
from urllib.request import urlopen
from zipfile import ZipFile

import psycopg
from dotenv import dotenv_values, set_key
from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / ".local" / "postgres"
DATA = RUNTIME / "data"
TOOLS = ROOT / ".tools"
ARCHIVE = "postgresql-18.7-4-windows-x64-binaries.zip"
SHA256 = "c9bf7cec5fc3943bd89a3212db22d23394b1b14fa021432395bd1cbd05e77347"
BIN = TOOLS / "postgres-18.7" / "pgsql" / "bin"
HOST = "127.0.0.1"
PORT = 55432
ADMIN = "walmart_admin"
APP = "walmart_app"
DATABASE = "walmart"
ENV = ROOT / ".env"


def install() -> None:
    """Install only server and client components from a pinned EDB distribution."""
    if all((BIN / f"{name}.exe").exists() for name in ("postgres", "pg_ctl", "initdb", "psql")):
        return
    TOOLS.mkdir(exist_ok=True)
    archive = TOOLS / ARCHIVE
    if not archive.exists():
        url = f"https://get.enterprisedb.com/postgresql/{ARCHIVE}"
        temporary = archive.with_suffix(".part")
        print("Downloading PostgreSQL 18.7 for Windows x64 ...", flush=True)
        with urlopen(url, timeout=180) as response, temporary.open("wb") as target:  # noqa: S310
            shutil.copyfileobj(response, target)
        temporary.replace(archive)
    with archive.open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != SHA256:
            raise SystemExit(f"Checksum mismatch. Verify or replace {archive.name}.")
    with ZipFile(archive) as package:
        for member in package.namelist():
            if member.startswith(("pgsql/bin/", "pgsql/lib/", "pgsql/share/")) or member.endswith(
                "_license.txt"
            ):
                package.extract(member, BIN.parents[1])


def pg(program: str, *args: str, check: bool = True) -> int:
    """Run a bundled utility with a fixed executable path and no shell."""
    result = subprocess.run(  # noqa: S603
        [str(BIN / f"{program}.exe"), "-D", str(DATA), *args], check=check, cwd=ROOT
    )
    return result.returncode


def credential(name: str) -> str:
    path = RUNTIME / name
    if not path.exists():
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="ascii") as handle:
            handle.write(secrets.token_urlsafe(32) + "\n")
    value = path.read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{32,}", value):
        raise SystemExit("Invalid local credential file. Restore the original cluster credentials.")
    return value


def provision() -> None:
    """Create the database with an unprivileged owner. Keep all passwords local."""
    app_password = credential("app.pass")
    with psycopg.connect(
        host=HOST,
        port=PORT,
        dbname="postgres",
        user=ADMIN,
        password=credential("admin.pass"),
        autocommit=True,
        connect_timeout=5,
    ) as conn:
        if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (APP,)).fetchone():
            conn.execute(
                sql.SQL(
                    "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {}"
                ).format(sql.Identifier(APP), sql.Literal(app_password))
            )
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DATABASE,)).fetchone():
            conn.execute(
                sql.SQL("CREATE DATABASE {} OWNER {}").format(
                    sql.Identifier(DATABASE), sql.Identifier(APP)
                )
            )
    local_url = f"postgresql://{APP}:{app_password}@{HOST}:{PORT}/{DATABASE}"
    with psycopg.connect(local_url, connect_timeout=5) as conn:
        version = conn.execute("SHOW server_version").fetchone()[0]
    print(f"PostgreSQL {version} ready at {HOST}:{PORT}/{DATABASE} as {APP}.")
    if not ENV.exists():
        shutil.copyfile(ROOT / ".env.example", ENV)
    current = os.environ.get("DATABASE_URL") or dotenv_values(ENV, interpolate=False).get(
        "DATABASE_URL"
    )
    if not current:
        set_key(ENV, "DATABASE_URL", local_url, quote_mode="never")
        print("Saved the local application URL to the ignored .env file.")
    elif current != local_url:
        print("Existing DATABASE_URL preserved. Check the target before running source commands.")


def start() -> None:
    install()
    RUNTIME.mkdir(parents=True, exist_ok=True)
    if not (DATA / "PG_VERSION").exists():
        credential("admin.pass")
        pg(
            "initdb",
            "-U",
            ADMIN,
            "--encoding=UTF8",
            "--locale=C",
            "--auth=scram-sha-256",
            f"--pwfile={RUNTIME / 'admin.pass'}",
        )
        with (DATA / "postgresql.conf").open("a", encoding="ascii") as config:
            config.write(
                f"\nlisten_addresses = '{HOST}'\nport = {PORT}\ntimezone = 'UTC'\n"
                "password_encryption = 'scram-sha-256'\n"
            )
    status = pg("pg_ctl", "status", check=False)
    if status == 3:
        pg("pg_ctl", "start", "-l", str(RUNTIME / "server.log"), "-w", "-t", "60")
    elif status != 0:
        raise SystemExit("Could not inspect the local cluster. Check .local/postgres/server.log.")
    provision()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("start", "status", "stop"))
    action = parser.parse_args().action
    if sys.platform != "win32":
        parser.error("This helper targets Windows x64. Set DATABASE_URL for other systems.")
    if action == "start":
        start()
    elif not (DATA / "PG_VERSION").exists():
        raise SystemExit("This project has no local PostgreSQL cluster yet.")
    elif action == "stop":
        pg("pg_ctl", "stop", "-m", "fast", "-w")
    else:
        raise SystemExit(pg("pg_ctl", "status", check=False))


if __name__ == "__main__":
    main()

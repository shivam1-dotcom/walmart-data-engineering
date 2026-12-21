"""Project-local Spark session for integration tests. Never imported on Databricks."""

import hashlib
import os
import sys
from http.client import IncompleteRead
from pathlib import Path
from tempfile import TemporaryDirectory
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from databricks_notebooks.shared.events import event

ROOT = Path(__file__).resolve().parents[2]
# fmt: off
JARS = {
    "io/delta/delta-storage/4.0.1/delta-storage-4.0.1.jar":
        "ecc42c5aaa51c423312d9e4e48aa4a12b34740bf2c37de0e8f279277ec3d12e4",
    "io/delta/delta-spark_2.13/4.0.1/delta-spark_2.13-4.0.1.jar":
        "a1e76860b19fe1e6b205a4ea7a9099a2f9575d39bb71d49b3e679b299d0efb91",
    "org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar":
        "9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881",
    "com/sparkutils/hadoop-bare-naked-local-fs/0.2.0/hadoop-bare-naked-local-fs-0.2.0.jar":
        "46d78ce812c264ffae076c25a7f5d3314f216212c160f6826f3e9f3a4bdb63c8",
}
# fmt: on


REPOSITORIES = (
    "https://repo.maven.apache.org/maven2",
    "https://maven-central.storage-download.googleapis.com/maven2",
)


def _install_jar(name: str, target: Path) -> None:
    """Try each pinned artifact on two Maven Central hosts without relaxing integrity."""
    checksum = JARS[name]
    for attempt in range(1, 4):
        index = (attempt - 1) % len(REPOSITORIES)
        url = f"{REPOSITORIES[index]}/{name}"
        try:
            with urlopen(url, timeout=90) as response:  # noqa: S310 - fixed HTTPS artifact list
                data = response.read()
        except (URLError, TimeoutError, ConnectionError, IncompleteRead) as exc:
            status = f"HTTP_{exc.code}" if isinstance(exc, HTTPError) else type(exc).__name__
            event(
                "spark_artifact",
                step=target.name,
                source_kind="central" if index == 0 else "mirror",
                attempt=attempt,
                status="retry" if attempt < 3 else "failed",
                error_type=status,
            )
            if attempt == 3:
                raise RuntimeError(
                    f"Could not download {target.name} after three attempts"
                ) from None
            sleep(2**attempt)
            continue

        if hashlib.sha256(data).hexdigest() != checksum:
            raise ValueError(f"Checksum mismatch for {target.name}")
        # A terminated process must not leave a truncated JAR under its final name.
        with TemporaryDirectory(dir=target.parent) as directory:
            pending = Path(directory) / target.name
            pending.write_bytes(data)
            pending.replace(target)
        return


def jars() -> list[Path]:
    directory = ROOT / ".tools" / "spark-jars"
    directory.mkdir(parents=True, exist_ok=True)
    paths = []
    for name, checksum in JARS.items():
        path = directory / name.rsplit("/", 1)[1]
        if not path.exists():
            _install_jar(name, path)
        if hashlib.sha256(path.read_bytes()).hexdigest() != checksum:
            raise ValueError(f"Unexpected local artifact {path.name}")
        paths.append(path)
    return paths


def local_session():
    from pyspark.sql import SparkSession

    java = ROOT / ".tools" / "jdk21"
    if java.is_dir():
        os.environ["JAVA_HOME"] = str(java)
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    warehouse = ROOT / ".local" / "spark"
    warehouse.mkdir(parents=True, exist_ok=True)
    artifacts = jars()
    builder = (
        SparkSession.builder.appName("walmart-bronze")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", "1g")
        .config("spark.driver.extraClassPath", os.pathsep.join(map(str, artifacts)))
        .config("spark.sql.warehouse.dir", warehouse.as_uri())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )
    if sys.platform == "win32":
        builder = builder.config(
            "spark.hadoop.fs.file.impl", "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem"
        ).config("spark.delta.logStore.file.impl", "io.delta.storage.LocalLogStore")
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session

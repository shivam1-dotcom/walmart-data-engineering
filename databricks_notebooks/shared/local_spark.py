"""Project-local Spark session for integration tests. Never imported on Databricks."""

import hashlib
import os
import sys
from pathlib import Path
from urllib.request import urlopen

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


def jars() -> list[Path]:
    directory = ROOT / ".tools" / "spark-jars"
    directory.mkdir(parents=True, exist_ok=True)
    paths = []
    for name, checksum in JARS.items():
        path = directory / name.rsplit("/", 1)[1]
        if not path.exists():
            url = f"https://repo.maven.apache.org/maven2/{name}"
            with urlopen(url, timeout=120) as response:  # noqa: S310 - fixed Maven artifacts
                data = response.read()
            if hashlib.sha256(data).hexdigest() != checksum:
                raise ValueError(f"Checksum mismatch for {path.name}")
            path.write_bytes(data)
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

# Dependencies and data provenance

This inventory belongs to the checked-in [lock](../uv.lock). It covers **107 external Python distributions** installed with the Spark, warehouse and development groups on Python 3.13. Every installed version matched the lock. All 529 source and wheel entries pointed to `files.pythonhosted.org` with SHA-256 hashes. Only the artifacts selected for installation were downloaded and checked by uv.

The [MIT license](../LICENSE) applies to original project material. Dependencies keep their own terms. For packages without a clear metadata expression, this review also used installed classifiers and license files. Labels describe upstream distribution metadata, with common variants normalized. Follow the linked distribution and its bundled notices for exact terms.

## What maintainers should check

- Review LGPL terms for `psycopg` and `psycopg-binary`, MPL terms for `certifi` and `pathspec`, alternatives in `text-unidecode` and the composite terms in `numpy` before shipping binaries or images.
- The repository distributes source, references and a lock. Bundled native libraries, every transitive JVM library, base-image system packages, browser binaries and service terms are outside this package-level review. Recheck those separately for the chosen deployment and retain applicable notices.
- Refresh this inventory when updating `uv.lock`. Run `uv sync --locked --group spark`, `uv pip check` and `uv audit --locked`, then compare `importlib.metadata` versions, license expressions and `.dist-info` notices with the lock. An OSV scan covers known advisories at execution time only.

## Data provenance

- [The generator](../sql_source/seed/generate.py) uses seeded pseudorandom data, Faker, an illustrative [catalog](../sql_source/seed/catalog.py) and reserved example email addresses. Prices, demand patterns, statuses, stores and shopper identities are synthetic. Public city names and US state labels provide geography.
- The [lookup tables](../data/lookups/) and [Corner Market](../examples/corner-market/retail.toml) files are project examples. [The sample](../dashboard/sample.json) and screenshots are aggregates rendered from the synthetic workflow. This independent project has no affiliation with Walmart and uses no Walmart data feed or customer export.
- Each new dataset needs its own provenance and sharing review. Reports embed every aggregate, even when a filter hides some rows. No dataset license or sharing permission for user-supplied data is implied.

## Tools outside the Python lock

| Component | Evidence and scope |
| --- | --- |
| Delta storage and Delta Spark 4.0.1, Hadoop local filesystem helper 0.2.0 | Apache-2.0 in the [storage](https://repo.maven.apache.org/maven2/io/delta/delta-storage/4.0.1/delta-storage-4.0.1.pom), [Spark](https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.13/4.0.1/delta-spark_2.13-4.0.1.pom) and [filesystem](https://repo.maven.apache.org/maven2/com/sparkutils/hadoop-bare-naked-local-fs/0.2.0/hadoop-bare-naked-local-fs-0.2.0.pom) Maven metadata. |
| [PostgreSQL JDBC 42.7.15](https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.pom) | BSD-2-Clause in Maven metadata. All four [JAR downloads](../databricks_notebooks/shared/local_spark.py) have fixed SHA-256 checks. Failed transfers can retry through the [Google-hosted Maven Central mirror](https://docs.cloud.google.com/docs/buildpacks/java#google_cloud_hosted_maven_central_mirror) with the same digest requirement. |
| [PostgreSQL](https://www.postgresql.org/about/licence/) | PostgreSQL License for the database. The Windows helper selects components from EDB 18.7-4. Compose uses a digest-pinned PostgreSQL 16 image. |
| [Airflow](https://github.com/apache/airflow), [uv](https://github.com/astral-sh/uv) | Apache-2.0 for Airflow, Apache-2.0 and MIT licensing for uv. [Dockerfile](../airflow/Dockerfile) pins 3.4.1 and 0.14.0 images by digest. |
| [Playwright Core](https://github.com/microsoft/playwright) and [Gitleaks](https://github.com/gitleaks/gitleaks/blob/master/LICENSE) | Apache-2.0 and MIT respectively. CI verifies Playwright Core 1.62.1 and Gitleaks 8.30.1 archives. These are testing tools. |
| [Temurin JDK](https://adoptium.net/temurin/) | Java 21 is required only for local Spark. Review the license and notices included in your JDK distribution. [Windows setup](../scripts/setup-spark.ps1) checks the selected archive. |

## Locked Python distributions

| Distribution | Version | Declared terms or notice family |
| --- | --- | --- |
| [agate](https://pypi.org/project/agate/1.9.1/) | 1.9.1 | MIT |
| [annotated-types](https://pypi.org/project/annotated-types/0.8.0/) | 0.8.0 | MIT |
| [arro3-core](https://pypi.org/project/arro3-core/0.9.1/) | 0.9.1 | MIT OR Apache-2.0 |
| [attrs](https://pypi.org/project/attrs/26.1.0/) | 26.1.0 | MIT |
| [babel](https://pypi.org/project/babel/2.19.0/) | 2.19.0 | BSD-3-Clause |
| [boto3](https://pypi.org/project/boto3/1.45.5/) | 1.45.5 | Apache-2.0 |
| [botocore](https://pypi.org/project/botocore/1.45.5/) | 1.45.5 | Apache-2.0 |
| [certifi](https://pypi.org/project/certifi/2026.11.20/) | 2026.11.20 | MPL-2.0 |
| [cffi](https://pypi.org/project/cffi/2.1.1/) | 2.1.1 | MIT-0 |
| [charset-normalizer](https://pypi.org/project/charset-normalizer/3.5.3/) | 3.5.3 | MIT |
| [click](https://pypi.org/project/click/8.5.1/) | 8.5.1 | BSD-3-Clause |
| [colorama](https://pypi.org/project/colorama/0.4.6/) | 0.4.6 | BSD-3-Clause |
| [coverage](https://pypi.org/project/coverage/7.18.0/) | 7.18.0 | Apache-2.0 |
| [cryptography](https://pypi.org/project/cryptography/51.0.1/) | 51.0.1 | Apache-2.0 OR BSD-3-Clause |
| [daff](https://pypi.org/project/daff/1.4.2/) | 1.4.2 | MIT |
| [databricks-sdk](https://pypi.org/project/databricks-sdk/0.157.0/) | 0.157.0 | Apache-2.0 |
| [databricks-sql-connector](https://pypi.org/project/databricks-sql-connector/4.9.0/) | 4.9.0 | Apache-2.0 |
| [dbt-adapters](https://pypi.org/project/dbt-adapters/1.24.6/) | 1.24.6 | Apache-2.0 |
| [dbt-common](https://pypi.org/project/dbt-common/1.38.0/) | 1.38.0 | Apache-2.0 |
| [dbt-core](https://pypi.org/project/dbt-core/1.12.8/) | 1.12.8 | Apache-2.0 |
| [dbt-core-experimental-parser](https://pypi.org/project/dbt-core-experimental-parser/2.0.15/) | 2.0.15 | Apache-2.0 |
| [dbt-databricks](https://pypi.org/project/dbt-databricks/1.13.2/) | 1.13.2 | Apache-2.0 |
| [dbt-duckdb](https://pypi.org/project/dbt-duckdb/1.12.0/) | 1.12.0 | Apache-2.0 |
| [dbt-extractor](https://pypi.org/project/dbt-extractor/0.6.0/) | 0.6.0 | Apache-2.0 |
| [dbt-protos](https://pypi.org/project/dbt-protos/1.0.615/) | 1.0.615 | Apache-2.0 |
| [dbt-spark](https://pypi.org/project/dbt-spark/1.10.3/) | 1.10.3 | Apache-2.0 |
| [deepdiff](https://pypi.org/project/deepdiff/8.6.2/) | 8.6.2 | MIT |
| [delta-spark](https://pypi.org/project/delta-spark/4.0.1/) | 4.0.1 | Apache-2.0 |
| [deltalake](https://pypi.org/project/deltalake/1.7.0/) | 1.7.0 | Apache-2.0 |
| [deprecated](https://pypi.org/project/deprecated/3.0.1/) | 3.0.1 | MIT |
| [duckdb](https://pypi.org/project/duckdb/2.0.1/) | 2.0.1 | MIT |
| [et-xmlfile](https://pypi.org/project/et-xmlfile/2.0.0/) | 2.0.0 | MIT |
| [faker](https://pypi.org/project/faker/40.83.0/) | 40.83.0 | MIT |
| [google-auth](https://pypi.org/project/google-auth/2.63.7/) | 2.63.7 | Apache-2.0 |
| [idna](https://pypi.org/project/idna/3.22/) | 3.22 | BSD-3-Clause |
| [importlib-metadata](https://pypi.org/project/importlib-metadata/10.2.0/) | 10.2.0 | Apache-2.0 |
| [iniconfig](https://pypi.org/project/iniconfig/2.3.1/) | 2.3.1 | MIT |
| [isodate](https://pypi.org/project/isodate/0.7.2/) | 0.7.2 | BSD-3-Clause |
| [jinja2](https://pypi.org/project/jinja2/3.1.6/) | 3.1.6 | BSD-3-Clause |
| [jmespath](https://pypi.org/project/jmespath/1.1.0/) | 1.1.0 | MIT |
| [jsonschema](https://pypi.org/project/jsonschema/4.26.0/) | 4.26.0 | MIT |
| [jsonschema-specifications](https://pypi.org/project/jsonschema-specifications/2025.9.1/) | 2025.9.1 | MIT |
| [lazy-importer](https://pypi.org/project/lazy-importer/0.1.0/) | 0.1.0 | Apache-2.0 |
| [leather](https://pypi.org/project/leather/0.4.1/) | 0.4.1 | MIT |
| [lz4](https://pypi.org/project/lz4/4.4.5/) | 4.4.5 | BSD-3-Clause |
| [markupsafe](https://pypi.org/project/markupsafe/3.0.4/) | 3.0.4 | BSD-3-Clause |
| [mashumaro](https://pypi.org/project/mashumaro/3.17/) | 3.17 | Apache-2.0 |
| [metricflow](https://pypi.org/project/metricflow/0.214.0/) | 0.214.0 | Apache-2.0 |
| [more-itertools](https://pypi.org/project/more-itertools/10.8.0/) | 10.8.0 | MIT |
| [moto](https://pypi.org/project/moto/5.2.7/) | 5.2.7 | Apache-2.0 |
| [msgpack](https://pypi.org/project/msgpack/1.2.4/) | 1.2.4 | Apache-2.0 |
| [networkx](https://pypi.org/project/networkx/3.7/) | 3.7 | BSD-3-Clause |
| [numpy](https://pypi.org/project/numpy/2.5.5/) | 2.5.5 | BSD-3-Clause AND 0BSD AND MIT AND Zlib AND CC0-1.0 |
| [oauthlib](https://pypi.org/project/oauthlib/4.0.1/) | 4.0.1 | BSD-3-Clause |
| [openpyxl](https://pypi.org/project/openpyxl/3.1.5/) | 3.1.5 | MIT |
| [opentelemetry-api](https://pypi.org/project/opentelemetry-api/1.46.2/) | 1.46.2 | Apache-2.0 |
| [orderly-set](https://pypi.org/project/orderly-set/5.5.0/) | 5.5.0 | MIT |
| [packaging](https://pypi.org/project/packaging/26.4/) | 26.4 | Apache-2.0 OR BSD-2-Clause |
| [pandas](https://pypi.org/project/pandas/3.1.2/) | 3.1.2 | BSD-3-Clause |
| [parsedatetime](https://pypi.org/project/parsedatetime/2.6/) | 2.6 | Apache-2.0 |
| [pathspec](https://pypi.org/project/pathspec/1.0.4/) | 1.0.4 | MPL-2.0 |
| [pluggy](https://pypi.org/project/pluggy/1.7.0/) | 1.7.0 | MIT |
| [protobuf](https://pypi.org/project/protobuf/6.33.6/) | 6.33.6 | BSD-3-Clause |
| [psycopg](https://pypi.org/project/psycopg/3.3.10/) | 3.3.10 | LGPL-3.0-only |
| [psycopg-binary](https://pypi.org/project/psycopg-binary/3.3.10/) | 3.3.10 | LGPL-3.0-only |
| [py-partiql-parser](https://pypi.org/project/py-partiql-parser/0.6.3/) | 0.6.3 | MIT |
| [py4j](https://pypi.org/project/py4j/0.10.9.9/) | 0.10.9.9 | BSD-3-Clause |
| [pyarrow](https://pypi.org/project/pyarrow/26.0.1/) | 26.0.1 | Apache-2.0 |
| [pyasn1](https://pypi.org/project/pyasn1/0.6.5/) | 0.6.5 | BSD-2-Clause |
| [pyasn1-modules](https://pypi.org/project/pyasn1-modules/0.4.2/) | 0.4.2 | BSD-2-Clause |
| [pybreaker](https://pypi.org/project/pybreaker/1.4.1/) | 1.4.1 | BSD-3-Clause |
| [pycparser](https://pypi.org/project/pycparser/3.12/) | 3.12 | BSD-3-Clause |
| [pydantic](https://pypi.org/project/pydantic/2.12.5/) | 2.12.5 | MIT |
| [pydantic-core](https://pypi.org/project/pydantic-core/2.41.5/) | 2.41.5 | MIT |
| [pygments](https://pypi.org/project/pygments/2.21.0/) | 2.21.0 | BSD-2-Clause |
| [pyjwt](https://pypi.org/project/pyjwt/2.15.1/) | 2.15.1 | MIT |
| [pyspark](https://pypi.org/project/pyspark/4.0.5/) | 4.0.5 | Apache-2.0 |
| [pytest](https://pypi.org/project/pytest/9.2.0/) | 9.2.0 | MIT |
| [python-dateutil](https://pypi.org/project/python-dateutil/2.9.0.post0/) | 2.9.0.post0 | Apache-2.0 and BSD-3-Clause terms |
| [python-dotenv](https://pypi.org/project/python-dotenv/1.2.4/) | 1.2.4 | BSD-3-Clause |
| [python-slugify](https://pypi.org/project/python-slugify/9.2.1/) | 9.2.1 | MIT |
| [pytimeparse](https://pypi.org/project/pytimeparse/1.1.10/) | 1.1.10 | MIT |
| [pytz](https://pypi.org/project/pytz/2026.6/) | 2026.6 | MIT |
| [pyyaml](https://pypi.org/project/pyyaml/6.0.5/) | 6.0.5 | MIT |
| [rapidfuzz](https://pypi.org/project/rapidfuzz/3.14.7/) | 3.14.7 | MIT |
| [referencing](https://pypi.org/project/referencing/0.37.0/) | 0.37.0 | MIT |
| [requests](https://pypi.org/project/requests/2.34.2/) | 2.34.2 | Apache-2.0 |
| [responses](https://pypi.org/project/responses/0.26.3/) | 0.26.3 | Apache-2.0 |
| [rpds-py](https://pypi.org/project/rpds-py/2026.9.1/) | 2026.9.1 | MIT |
| [ruff](https://pypi.org/project/ruff/0.17.8/) | 0.17.8 | MIT |
| [s3transfer](https://pypi.org/project/s3transfer/0.19.4/) | 0.19.4 | Apache-2.0 |
| [six](https://pypi.org/project/six/1.17.0/) | 1.17.0 | MIT |
| [snowplow-tracker](https://pypi.org/project/snowplow-tracker/1.1.1/) | 1.1.1 | Apache-2.0 |
| [sqlglot](https://pypi.org/project/sqlglot/30.41.0/) | 30.41.0 | MIT |
| [sqlparams](https://pypi.org/project/sqlparams/6.2.0/) | 6.2.0 | MIT |
| [sqlparse](https://pypi.org/project/sqlparse/0.6.1/) | 0.6.1 | BSD-3-Clause |
| [tabulate](https://pypi.org/project/tabulate/0.10.0/) | 0.10.0 | MIT |
| [text-unidecode](https://pypi.org/project/text-unidecode/1.3/) | 1.3 | Artistic or GPL (see installed license) |
| [thrift](https://pypi.org/project/thrift/0.25.0/) | 0.25.0 | Apache-2.0 |
| [typing-extensions](https://pypi.org/project/typing-extensions/4.16.0/) | 4.16.0 | PSF-2.0 |
| [typing-inspection](https://pypi.org/project/typing-inspection/0.4.5/) | 0.4.5 | MIT |
| [tzdata](https://pypi.org/project/tzdata/2026.6/) | 2026.6 | Apache-2.0 |
| [urllib3](https://pypi.org/project/urllib3/2.8.1/) | 2.8.1 | MIT |
| [werkzeug](https://pypi.org/project/werkzeug/3.1.9/) | 3.1.9 | BSD-3-Clause |
| [wrapt](https://pypi.org/project/wrapt/2.5.2/) | 2.5.2 | BSD-2-Clause |
| [xmltodict](https://pypi.org/project/xmltodict/1.1.1/) | 1.1.1 | MIT |
| [zipp](https://pypi.org/project/zipp/4.1.2/) | 4.1.2 | MIT |

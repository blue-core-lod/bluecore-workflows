
# Blue Core Workflows 

Minimal viable product (MVP) for using [Apache Airflow][AF] to manage Blue Core workflows
that interact with institutional integrated library systems (ILS) and/or
library services platform (LSP). Currently there are Directed Acyclic Graphs (DAG)
for Stanford and Cornell Sinopia-to-ILS/LSP workflows. Alma users with the Linked Data API 
enabled can use the Alma DAG for connecting Sinopia to Alma.

Dependency updates Github Actions are run on Sundays that generates a PR needing manual approval 
that is done on Mondays immediately followed by deployment to the three Blue Core environments.

---

## 🐳 Running Locally with Docker
Based on the documentation, [Running Airflow in Docker](https://airflow.apache.org/docs/apache-airflow/stable/start/docker.html).

>⚠️ **NOTE**: Make sure there is enough RAM available locally for the
> docker daemon, we recommend at least 5GB.

1. Clone repository: `git clone https://github.com/blue-core-lod/bluecore-workflows`
2. If it's commented out, uncomment the line `- ./dags:/opt/airflow/dags` in docker-compose.yaml (under `volumes`, under `x-airflow-common`).
3. Run `docker compose up` to start development docker environment
4. Access Airflow locally at http://localhost:8080
5. Access Keycloak locally at http://localhost:8081
---

## 🔐 Keycloak local development and credentials
Keycloak will automatically import realm config located at: `keycloak-export/bluecore-realm.json` \
when the Keycloak container starts. 
### 🔑 Logging into Airflow using Keycloak with developer credentials
This realm config contains the following:
> - Realm: `bluecore`
> - Client: `bluecore_api`
> - Username: `developer` #admin account
> - password: `123456`
> 
>⚠️ **Note**: Other account names that can be used are: `dev_op`,`dev_public`,`dev_user`, and `dev_viewer` with the same password. 
> These accounts reflect the roles associated in their name.
### 🔑 Logging into Keycloak master realm
You can also create a new realm and client in Keycloak by going to:
> - http://localhost:8081 
> - username: `admin` 
> - password: `admin`

###  💾 Exporting Keycloak realm configs
To export any changes to the bluecore realm config, you can use the following command:
```bash
   ./scripts/export-keycloak-realm.sh
````
This will export the realm config to the `keycloak-export/bluecore-realm.json` file.

---

## ✏️ Editing existing DAGs
The `dags/stanford.py` contains Stanford's Symphony and FOLIO workflows from
Sinopia editor user initiated process. The `dags/cornell.py` DAG is for Cornell's
FOLIO workflow. Editing either of these code files will change the DAG.

## 🆕 Adding a new DAG
In the `dags` subdirectory, add a python module for the DAG. Running Airflow
locally through Docker (see above), the DAG should appear in the list of DAGs
or display any errors in the DAG.

To add any new DAGs to `blue-core-lod/bluecore-workflows:latest` image, you can either
* build the image locally with `docker build -t blue-core-lod/bluecore-workflows:latest .` or,
* if commented out, uncomment the `build: .` line (under `x-airflow-common`) in `docker-compose.yaml`
while commenting out the previous line `image: ${AIRFLOW_IMAGE_NAME:-blue-core-lod/bluecore-workflows:latest}`.
---

## 🔌 Airflow Plugins
Plugin code lives in `ils_middleware/plugins`, so it is importable, tested, and
typechecked with the rest of the package. Airflow only discovers plugins by
importing the modules in its plugins folder, so each plugin also needs a module
in `plugins/` that imports its `AirflowPlugin` subclass.

Airflow gives every plugin its own FastAPI app under its own URL prefix, so
there is no single origin to hang assets off. What each plugin would otherwise
repeat --- where Airflow is served from, login, the Jinja environment, the
shared page chrome, styles and script, and a `static` mount --- comes from
[bluecore-airflow-common][AIRFLOW_COMMON]. A plugin keeps only its own page
templates (in `ils_middleware/plugins/templates`) and icons (in
`ils_middleware/plugins/static`), and a plugin template only needs:

```jinja
{% extends "bluecore/base.html" %}
{% block content %}...{% endblock %}
```

Each plugin mounts a
FastAPI app alongside the Airflow REST API (sharing its authentication) and
registers an [external view][EXTERNAL_VIEW] so that it shows up in the Airflow
navigation for logged in users, rendered in an iframe at `/plugin/<url_route>`.

The health plugin (`ils_middleware/plugins/health.py`) is the exception: it has
no page or login, only a JSON route at `/bluecore-health/` reporting the
installed bluecore-workflows and Airflow versions. The stack's nginx serves it
as `/workflows/health`, like `/api/health` and `/sinopia/health`.

---

## 🧾 Bulk updates
The `bulk_update` DAG applies one SPARQL UPDATE to each of the Blue Core Works,
Instances or Hubs listed in a CSV. Trigger it from the Airflow UI with:

* **file** --- a CSV in the uploads volume with a header row naming a `uri`
  column of Blue Core resource URIs. Other columns are ignored, so the list can
  carry a local identifier or a note about why a resource is on it.
* **query** --- the SPARQL UPDATE. It runs against each resource's own triples,
  with `?resource` bound to the resource being updated. `GRAPH`, `WITH`,
  `USING`, `SERVICE`, `LOAD`, `DROP`, `CLEAR`, `ADD`, `MOVE` and `COPY` are
  rejected --- `USING` and `SERVICE` would have rdflib fetch another graph, once
  per resource in the run. A resource is skipped and reported, rather than
  saved, if the update would delete it, change its `rdf:type` or anything under
  its `bf:adminMetadata`, start describing a different resource, change how it
  relates to another Work or Instance, or add triples bluecore-models discards
  on the way to the database.
* **dry_run** --- on by default: report the triples that would be added and
  removed for each resource without writing anything. Turn it off to apply the
  update, which records a version per resource against the user who triggered
  the run.

## 📡 Activity streams

The BFDB consumer is intended to run daily at midnight Eastern time.
The BFDB consumer requires seeded `bfdb_works` and `bfdb_instances` cursors in
`activity_streams_cursor`. Hubs are disabled by default, so Works and Instances
can run while the Hubs cursor stays at its saved position. To enable Hubs after
the initial LC load, ensure `bfdb_hubs` is seeded, set
`AIRFLOW_VAR_BFDB_HUBS_ENABLED=true` in the stack's `.env`, and recreate the
Airflow services so the DAG processor sees the new value. Set the flag to `false`
or remove it and recreate the services to pause Hubs again.

When enabled, the Hubs feed starts after all Works and Instances load batches
finish without errors. If there are no new Works or Instances, Hubs can still
run. All enabled feeds commit their cursors together after loading succeeds.

BFDB loads downloads as JSON-LD,
including the feed-specific `.work`, `.instance`, and `.hub` files. BFDB fetches
feed pages and resources over HTTPS from `id.loc.gov`. Each page must belong to
the requested LC collection, and each downloaded graph must contain the
requested resource with its expected BIBFRAME class. BFDB commits
the feed cursor proposals in one transaction after all mapped load batches
succeed without file errors. Each cursor can only move forward. Load or cursor
failures leave the downloads available for investigation and replay. After the
cursors commit, cleanup deletes the downloads and empty run directory. Retrying
cleanup skips files that were already deleted. Only one BFDB run is active at
a time.

After a failed DAG run, normally let the next scheduled run resume from the
saved cursors. Each run stages downloads in a fresh directory at
`/opt/airflow/uploads/bfdb/<RUN_ID>`. At startup, BFDB removes its run directories
last modified more than seven days ago, excluding the current run.

Retrying BFDB download collection with the same upstream paths reuses completed
JSON output when the source files have already been renamed or removed, and
finishes any interrupted source cleanup. Missing inputs without completed output
still fail collection.

The BCDB producer saves a single version cursor in `feed-state.json`.
Standalone Compose stores the cursor and feeds in `./uploads/bcdb` through
the shared `/opt/airflow/uploads` mount. At the start of a run the producer
briefly takes a PostgreSQL `SHARE` lock on `versions` and
reads the highest committed ID. It releases the lock before publishing in
ID order through that cutoff. This relies on the ascending `CACHE 1` sequence
assigning version IDs during inserts.

If the table is busy, BCDB retries after 1, 2, and 4 seconds. If the lock is
still unavailable, it logs the deferral and resumes from the saved cursor on a
later run.

### 📥 Consuming the BCDB feeds

Each resource type (`works`, `instances`, and `hubs`) has a public collection
at `/<resource-type>/activitystreams/feed`. Each collection lists its `first`
and `last` page URLs and its `totalItems`. BCDB appends events in version ID
order. For newly published events, `published` is the UTC timestamp assigned
when BCDB starts publishing the batch. Retries reuse that timestamp.
`object.updated` gives the version's `created_at` when known and is omitted
otherwise. The first version appears as an `Add`, including when its change
time is unknown. Previously published events retain their existing fields.

1. Keep a separate checkpoint for each feed with the page URL, the number of
   items handled on that page, and the total handled across pages. At the start
   of a run, read the collection and use its `totalItems` as the upper bound
   for that run. Start at `first` on the initial run.
2. Fetch the checkpointed page again and resume at
   `orderedItems[items_processed:]`. The last page can grow and gain a `next`
   link between runs. Follow `next` until you reach the captured bound.


## 📚 MARC loads
The `marc_loader` DAG loads a file of MARC records into Blue Core as BIBFRAME,
started from the Graph Toolbox's MARC to BIBFRAME page. How it works, its
options and its reports are in [docs/marc-loader.md](docs/marc-loader.md).

## 📊 DAG run reports
A DAG that reports on its run writes the report to the reports volume, one
directory per DAG and one per run inside it, as JSON alongside a plain HTML
rendering:

```
reports/<dag_id>/<run_id>/report.json
reports/<dag_id>/<run_id>/index.html
```

`ils_middleware/tasks/report.py` writes them, and `BLUECORE_REPORTS_DIR`
overrides the location for a local run. Serving these through an Airflow plugin
is [issue #191](https://github.com/blue-core-lod/bluecore-workflows/issues/191).
---

## 📦 Dependency Management and Packaging
We are using [uv][UV] to manage dependency updates.\
Once you have uv installed, you can install the other project dependencies by running:
```bash
    # 📝 Note: This does not work initially with MacOS (Apple silicon) due to dependency errors compiling with C++
    uv sync
```
>⚠️ **Note**: In local development to avoid dependency errors using MacOS (Apple silicon), follow the: **[📝 Apple Silicon Dependency Install Guide](https://github.com/blue-core-lod/bluecore_info/wiki/bluecore-workflows-apple-silicon-install)**
> 
---

## 🧪 Automated Tests
The [pytest][PYTEST] framework is used to run the tests.  Tests can be invoked manually by calling `uv run pytest` (which will save an xml formatted [coverage report][PYTESTCOV], as well as printing the coverage report to the terminal).

## 🛠️ Building Python Package
If you plan on building a local Docker image, be sure to build the Python
installation wheel first by running `uv build`.

## 🔍 Typechecking
The [mypy][MYPY] static type checker is used to find type errors (parameter passing, assignment, return, etc of incompatible value types).  CI runs `uv run mypy --ignore-missing-imports .` (as not all imports have type info available).

## 🔎 Linting
The [flake8][FLK8] Python code linter can be manually run by invoking `uv run flake8` from
the command-line. Configuration options are in the `setup.cfg` file, under the flake8 section.

## 🧹 Code formatting
Code can be auto-formatted using [ruff][RUFF].
To have Black apply formatting: `uv run ruff format .`

[AF]: https://airflow.apache.org/
[BLACK]: https://black.readthedocs.io/
[FLK8]: https://flake8.pycqa.org/en/latest/
[POET]: https://python-poetry.org/
[PYTEST]: https://docs.pytest.org/
[PYTESTCOV]: https://github.com/pytest-dev/pytest-cov
[MYPY]: https://mypy.readthedocs.io/en/stable/
[UV]: https://docs.astral.sh/uv/
[RUFF]: https://docs.astral.sh/ruff/
[AIRFLOW_COMMON]: https://github.com/blue-core-lod/bluecore-airflow-common
[EXTERNAL_VIEW]: https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/plugins.html#external-views

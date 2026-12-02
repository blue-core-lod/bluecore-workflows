# Loading MARC records

The `marc_loader` DAG loads a file of MARC records into Blue Core as BIBFRAME,
one record at a time. Catalogers start it from the Graph Toolbox's MARC to
BIBFRAME page ([graph-toolbox#46]), which hands the DAG the file and the
options they picked, and later serves them the reports the run wrote.

## The parts

```mermaid
flowchart LR
  cataloger([Cataloger])

  subgraph toolbox["Graph Toolbox, an Airflow plugin"]
    page["MARC to BIBFRAME page"]
    api["Toolbox API"]
  end

  subgraph airflow["Airflow"]
    rest["REST API"]
    dag["marc_loader DAG"]
  end

  uploads[("uploads volume")]
  reports[("reports volume")]
  mb["marc-bibframe<br/>LC marc2bibframe2 XSLT"]
  models["bluecore-models"]
  db[("Blue Core database")]

  cataloger --> page --> api
  api -- "MARC file" --> uploads
  api -- "start a run with the options,<br/>check its state" --> rest
  rest --> dag
  uploads -- "MARC file" --> dag
  dag -- "each record as MARC XML" --> mb
  mb -- "BIBFRAME graph" --> dag
  dag -- "plan, resolve, save" --> models
  models -- "find by derivedFrom,<br/>save Works, Instances, versions" --> db
  dag -- "import.csv, duplicates.csv,<br/>summary" --> reports
  reports -- "reports to download" --> api
```

- **Graph Toolbox** (`graph-toolbox`) runs inside Airflow as a plugin. Its API
  stores each upload on the uploads volume, starts `marc_loader` through the
  Airflow REST API as the signed-in user, and reads the run's reports back from
  the reports volume. Two volumes keep the Toolbox and the DAG apart: neither
  calls the other's code.
- **`marc_loader`** (`ils_middleware/dags/marc_loader.py`, with the work in
  `ils_middleware/tasks/marc_loader.py`) reads the upload, converts and saves
  each record, and writes the reports. It never moves or deletes the upload;
  the Toolbox owns it.
- **[marc-bibframe]** converts a MARC XML record to a BIBFRAME graph by running
  the Library of Congress's [marc2bibframe2] XSLT.
- **bluecore-models** saves the graph. A `SavePlan` first *resolves* against
  the database, read-only, to work out what saving would do, then *applies*,
  which writes the Work and Instance and records a version of each.

## A run

The Toolbox sends these options in the run's conf. A run started from the
Airflow UI sets the same ones, except `user_uid`, as its parameters.

| Option | Default | What it does |
|---|---|---|
| `marc_file` | | The upload: binary MARC or MARC XML, told apart by its content |
| `dry_run` | `true` | Resolve every record but save nothing |
| `duplicate_policy` | `skip_report` | What to do with a record already in Blue Core |
| `duplicate_report` | `false` | Also write `duplicates.csv` |
| `export_to_lsp` | `false` | Not supported yet: `true` fails the run |
| `org_code` | none | The organization for records without a 003; the Toolbox doesn't send it yet |
| `user_uid` | none | The Keycloak user the saved versions are recorded against. Read from the conf only, so a run started from the Airflow UI saves its versions with no user |

The run has two tasks. `bluecore_db_info` looks up the database connection, and
`load` does the rest:

1. **Check before loading.** Bad options, a missing file, or a file that isn't
   MARC fail the run before any record is saved.
2. **Load each record, in file order:**
   1. Name it by its 003 and 001 (see below).
   2. Convert it to BIBFRAME with marc-bibframe's copy of LC's marc2bibframe2
      XSLT.
   3. Resolve its `SavePlan` to find out whether its Work or Instance is
      already in Blue Core.
   4. If it is, apply the duplicate policy:
      - `skip_report` leaves it alone and reports it as skipped;
      - `create_new` converts it again under a name for this run only, and
        loads it as a new copy.
   5. Save it, unless this is a dry run. Each record commits on its own.
   6. Write its row to `import.csv`, and to `duplicates.csv` if it matched and
      a duplicate report was asked for.
3. **Write the summary**, and fail the run if any record failed.

Records load one after another, so a record repeated in the file finds the
copy saved before it, just as a later reload would. A dry run saves nothing,
so it reports both copies as "would create".

## Finding a record again

A record's name in Blue Core comes from its own MARC identity, the organization
in its 003 and the control number in its 001:

```
urn:x-marc-bibframe:DLC:92005291#Work
urn:x-marc-bibframe:DLC:92005291#Instance
```

The save keeps these URNs as the Work's and Instance's `bf:derivedFrom`.
Resolving looks them up there, so loading the same record again finds what the
first load saved, as it does for records loaded from BIBFRAME. A record with no
003 takes its organization from `org_code`.

A record with no 001, or no organization at all, is named for this run only.
It loads, and its row says it has no stable identity, but loading the file
again makes another copy, and `skip_report` can't prevent it.

## Reports

A run writes its reports to `reports/marc_loader/<run_id>/` on the reports
volume:

- **`import.csv`** has a row for every record in the file: its place in the
  file, 001, 003 and title, a status, the Blue Core Work and Instance, the
  record's URN, and a note. The status is `created`, `skipped` or `failed`, or
  `would create` or `would skip` in a dry run.
- **`duplicates.csv`**, when asked for, has the same columns for each record
  found in Blue Core, with the Work and Instance it matched and the policy
  applied.
- **`report.json`** and **`index.html`** hold the summary: how many records
  were read, created, skipped and failed, and the first 100 errors.

Each CSV is written as `name.csv.partial` and renamed into place when the load
finishes, so the Toolbox never serves half of one.

## When something goes wrong

- **One record fails** (it can't be read, converted or saved): its row says
  why, the load carries on, and the run fails at the end so the failure is
  noticed. The records saved before and after it stay saved.
- **The run is cancelled**: the records it saved stay saved. Airflow stops the
  task without letting it finish, so the rows it got to are left in
  `import.csv.partial`, and there's no summary.
- **The run is cleared and run again** in the Airflow UI: it starts from the top
  of the file. Under `skip_report`, the records the first attempt saved come
  back as skipped, "already in Blue Core".
- **Two runs load the same file at once**: each can miss what the other is
  saving, and save the same record twice.

## Not supported yet

The DAG accepts these options and fails the run, saying they're not supported
yet:

- `duplicate_policy: replace`, which would save the incoming record over the
  matched Work or Instance, keeping its URI;
- `duplicate_policy: export_only`, which would leave Blue Core alone and export
  the matched Work or Instance to the library's LSP;
- `export_to_lsp: true`, which would export the loaded records to the LSP.

A record is found in Blue Core only by its URN. Matching by ISBN, LCCN or other
identifiers, which would find a record that came from somewhere else, isn't
part of this DAG.

[graph-toolbox#46]: https://github.com/blue-core-lod/graph-toolbox/issues/46
[marc-bibframe]: https://github.com/blue-core-lod/marc-bibframe
[marc2bibframe2]: https://github.com/lcnetdev/marc2bibframe2

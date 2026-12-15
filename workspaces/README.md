# Workspace exports from demo.yeedu.io

A snapshot, taken 2026-12-15, of every notebook in the seven active
workspaces on demo.yeedu.io, one folder per workspace. Each folder has the
layout Yeedu's workspace export produces:

- `<workspace>.yeedu` holds one entry per notebook (cluster, language, Spark
  settings) and any job configs the export carried.
- Each notebook sits at the path it has inside the workspace, which is what
  its entry's `notebook_file_path` points at.

Cell outputs were stripped on export. Notebooks that read a database take the
password from an environment variable; no credentials are stored here.

Each folder has its own README covering what every notebook does, the
tables it reads and writes, how to run it, and where its input data comes
from.

| Folder | Notebooks | What it is |
|---|---|---|
| [`demo_workspace`](demo_workspace/README.md) | 25 (the enabled ones; 86 more are disabled) | The shared demo workspace: industry summaries, benchmarks, ML and platform-feature demos |
| [`ins_claims`](ins_claims/README.md) | 6 | Insurance claims medallion pipeline over a Postgres source |
| [`pharma_safety`](pharma_safety/README.md) | 6 | Pharmacovigilance medallion pipeline over a Postgres source |
| [`nbfc`](nbfc/README.md) | 6, plus 2 job scripts | NBFC lending medallion pipeline over a Postgres source |
| [`medallion_tpcds`](medallion_tpcds/README.md) | 9 | TPC-DS retail medallion demo |
| [`mcp`](mcp/README.md) | 3 | Scratch workspace: a synthetic e-commerce data generator, an NYC taxi explorer and two taxi query jobs |
| [`ecommerce`](ecommerce/README.md) | 1 | One empty notebook; the workspace's scripts are not exported |

A Yeedu export carries notebooks and job configs, not other workspace files.
The one exception added by hand is `nbfc/pipelines/nbfc/`, whose two Python
scripts are the source of the `nbfc` jobs.

`demo_workspace` was exported differently. Yeedu's whole-workspace export
fails on it because the workspace's own clone of this repo has an invalid
`nyc_taxi_analytics.ipynb`, so each notebook was exported on its own and the
25 configs were merged into `demo_workspace.yeedu`. Its
`yeedu-demo-env-setup/` subfolder is that clone's path inside the workspace:
those 13 notebooks are the versions the demo runs, which may differ from the
copies under the top-level `notebooks/`.

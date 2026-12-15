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

| Folder | Notebooks |
|---|---|
| `demo_workspace` | 25 (the enabled ones; 86 more are disabled) |
| `ins_claims` | 6 |
| `mcp` | 3 |
| `pharma_safety` | 6 |
| `nbfc` | 6 |
| `ecommerce` | 1 |
| `medallion_tpcds` | 9 |

`demo_workspace` was exported differently. Yeedu's whole-workspace export
fails on it because the workspace's own clone of this repo has an invalid
`nyc_taxi_analytics.ipynb`, so each notebook was exported on its own and the
25 configs were merged into `demo_workspace.yeedu`. Its
`yeedu-demo-env-setup/` subfolder is that clone's path inside the workspace:
those 13 notebooks are the versions the demo runs, which may differ from the
copies under the top-level `notebooks/`.

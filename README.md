# qlib_agent_web

RD / Freqtrade pipeline web dashboard (single-file Python app).

## Features

- Service health and cycle progress
- Live iteration panel (runId / iter / stage / latest line)
- Run history table with filter/sort
- Cycle compare / gates heatmap / run diff
- Run detail + logs preview

## Run

```bash
python3 pipeline_dashboard.py --host 0.0.0.0 --port 19910
```

Open: `http://127.0.0.1:19910`

## Notes

- This script currently reads local paths under:
  - `/home/jiumu/apps/rd-agent-freqtrade-integration/runs/...`
- If you deploy elsewhere, update the path constants near the top of the file.

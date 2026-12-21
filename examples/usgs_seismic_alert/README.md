# USGS Global Earthquake Triage & Bulletin (`usgs_seismic_alert`)

Demonstrates a live telemetry `python_action` $\rightarrow$ `operator_action`
$\rightarrow$ `python_action` pipeline tapping the official, zero-auth **USGS
M4.5+ GeoJSON Feed**
(`https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_day.geojson`).

## DAG Topology

```mermaid
flowchart LR
    S1["1. fetch_usgs_feed<br/>(python_action)<br/>Poll USGS M4.5+ GeoJSON feed"] -->|event_count > 0| S2["2. incident_commander_gate<br/>(operator_action)<br/>Review strongest event & select severity"]
    S2 -->|payload.outputs.incident_commander_gate.approved == true| S3["3. emit_bulletin<br/>(python_action)<br/>Write /tmp/usgs_bulletin.md"]
```

## Quick Run

```bash
# 1. Poll live USGS feed and pause at 'incident_commander_gate'
lightflow start --lightflow=examples/usgs_seismic_alert/lightflow.yaml --log_id=usgs_01

# 2. Approve and classify severity (--log_id remembers the manifest)
lightflow resume \
  --log_id=usgs_01 \
  --stage=incident_commander_gate \
  --resolution=APPROVE \
  --payload='{"severity": "ADVISORY"}'

# 3. View the bulletin (defaults to <tempdir>/usgs_bulletin.md; e.g. /tmp/usgs_bulletin.md on POSIX or %TEMP%\usgs_bulletin.md on Windows)
cat /tmp/usgs_bulletin.md
```

from pathlib import Path

import pandas as pd
import pytest
from deltalake import write_deltalake
from streamlit.testing.v1 import AppTest

pytestmark = pytest.mark.dashboard
ROOT = Path(__file__).resolve().parents[2]


def test_energy_and_pipeline_views_distinguish_missing_power(tmp_path, monkeypatch):
    now = pd.Timestamp("2026-12-21T14:00:00Z")
    tables = {
        "gold_hvac_metrics_current": [{
            "site_id": "site", "device_id": "ahu", "window_start": now,
            "window_status": "FINAL", "energy_kwh": float("nan"),
            "coverage": 0.0, "incomplete": True, "avg_zone_temp_c": 24.0,
        }],
        "ops_pipeline_stage_runs": [{
            "stage_name": "gold_metrics", "status": "SUCCEEDED", "event_at": now,
            "duration_seconds": 1.0, "input_rows": 1, "error_message": "",
        }],
    }
    for name, rows in tables.items():
        write_deltalake(tmp_path / "delta" / name, pd.DataFrame(rows))
    monkeypatch.setenv("HVACPULSE_DATA_ROOT", str(tmp_path))

    app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=30).run()

    assert not app.exception
    metrics = {m.label: m.value for m in app.metric}
    assert metrics["Observed energy (final kWh)"] == "—"
    assert metrics["Incomplete windows"] == "1"
    assert any("stage_name" in df.value and df.value["stage_name"].tolist() == ["gold_metrics"]
               for df in app.dataframe)

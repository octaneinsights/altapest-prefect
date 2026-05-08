from pathlib import Path
import ast

ROOT = Path(__file__).resolve().parents[2]
CANARY_FLOW_FILES = [
    ROOT / "flows" / "deploy_flows_snowflake_prefect3_canary.py",
    ROOT / "flows" / "fieldroutes_etl_flow_snowflake_prefect3_canary.py",
]
PREFECT_YAML = ROOT / "prefect.yaml"
BRANCH = "feat/fieldroutes-prefect3-canary"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_canary_files_parse_and_exist():
    for path in CANARY_FLOW_FILES:
        assert path.exists(), f"Missing canary file: {path}"
        ast.parse(_read(path), filename=str(path))


def test_canary_extraction_path_avoids_prefect_task_engine_surfaces():
    forbidden = [
        "from prefect import flow, task",
        "from prefect import task",
        "@task",
        "task_runner=",
        "ConcurrentTaskRunner",
        "from prefect.futures import as_completed",
        "fetch_entity.submit(",
    ]
    for path in CANARY_FLOW_FILES:
        text = _read(path)
        for marker in forbidden:
            assert marker not in text, f"{marker!r} must not appear in {path}"


def test_canary_orchestrator_uses_canary_fetch_entity_dependency():
    text = _read(ROOT / "flows" / "deploy_flows_snowflake_prefect3_canary.py")
    assert "fieldroutes_etl_flow_snowflake_prefect3_canary import fetch_entity, ENTITY_META" in text
    assert "fieldroutes_etl_flow_snowflake import fetch_entity" not in text
    assert "FieldRoutes_Nightly_ETL_Snowflake_Prefect3_Canary" in text
    assert "FieldRoutes_CDC_ETL_Snowflake_Prefect3_Canary" in text


def test_prefect_yaml_has_manual_branch_pinned_canary_deployments():
    text = _read(PREFECT_YAML)
    expected = {
        "fieldroutes-nightly-etl-prefect3-canary": "flows/deploy_flows_snowflake_prefect3_canary.py:run_nightly_fieldroutes_etl",
        "fieldroutes-cdc-etl-prefect3-canary": "flows/deploy_flows_snowflake_prefect3_canary.py:run_cdc_fieldroutes_etl",
    }
    for name, entrypoint in expected.items():
        assert f"name: {name}" in text
        assert f"entrypoint: {entrypoint}" in text
    assert text.count(f"branch: {BRANCH}") >= len(expected)

    for name in expected:
        start = text.index(f"name: {name}")
        end_candidates = [idx for idx in [text.find("\n  - name:", start + 1), len(text)] if idx != -1]
        block = text[start:min(end_candidates)]
        assert "schedule: null" in block
        assert "prefect==3.6.26" not in block
        assert "prefect3-canary" in block

"""Record how dag-factory itself merges the files in tests/corpus/dagfactory.

Run it where Airflow is installed, once for each version, with that version on the import path:

    python tests/migration/record_dag_factory.py 2e2ca5e
    python tests/migration/record_dag_factory.py 1.1.0

It replaces the results of that version in expected.json. The merging is done by dag-factory. Only
the objects in the files are replaced by stand-ins, so that nothing they name has to be installed.
"""

import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

CORPUS = Path(__file__).parents[1] / "corpus/dagfactory"
EXPECTED = CORPUS / "expected.json"
FOLDERS = ("airflow3", "rules")


class StandIn:
    def __init__(self, path: str, args: tuple[Any, ...], fields: dict[str, Any]) -> None:
        self.content = {"__type__": path, **({"__args__": list(args)} if args else {}), **fields}


def to_json(value: object) -> object:
    if isinstance(value, StandIn):
        return value.content
    if isinstance(value, date):
        return {"$date": value.isoformat()}
    raise TypeError(type(value).__name__)


def record() -> dict[str, dict[str, Any]]:
    # Only this script needs dag-factory.
    from dagfactory import dagbuilder, dagfactory, utils  # type: ignore[import-not-found]

    utils.import_string = lambda path: lambda *args, **fields: StandIn(path, args, fields)

    def merge_only(self: Any) -> dict[str, Any]:
        if hasattr(self, "_normalise_inherited_task_configs"):
            self._normalise_inherited_task_configs()
        merged = utils.merge_configs(self.dag_config, self.default_config)
        merged["tasks"] = self._normalise_tasks_config(merged.get("tasks"))
        merged["task_groups"] = self._normalise_task_groups_config(merged.get("task_groups"))
        return {"dag_id": self.dag_name, "dag": merged}

    dagbuilder.DagBuilder.build = merge_only
    dagfactory._DagFactory._serialise_config_md = staticmethod(lambda *_: "")

    result = {}
    for folder in FOLDERS:
        for file in sorted((CORPUS / folder).rglob("*.yml")):
            if file.name in ("defaults.yml", "defaults.yaml"):
                continue
            factory = dagfactory._DagFactory(str(file), defaults_config_path=str(CORPUS / folder))
            built = factory.build_dags()
            # The release returns only the DAGs, and raises its errors.
            dags, error = built if isinstance(built, tuple) else (built, None)
            if error is not None:
                raise RuntimeError(f"dag-factory cannot build {file}: {error}")
            result[file.relative_to(CORPUS).as_posix()] = dags
    return result


if __name__ == "__main__":
    (version,) = sys.argv[1:]
    expected = json.loads(EXPECTED.read_text(encoding="utf-8")) if EXPECTED.exists() else {}
    expected[version] = json.loads(json.dumps(record(), default=to_json))
    text = json.dumps(expected, indent=1, sort_keys=True) + "\n"
    EXPECTED.write_text(text, encoding="utf-8", newline="\n")

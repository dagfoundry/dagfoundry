"""The files of a starter project."""

STARTER_FILES = {
    "pipelines/example.yaml": """\
version: 1

pipeline:
  name: example_pipeline
  schedule: "@daily"
  start_date: "2026-01-01"

tasks:
  extract:
    uses: shell.run@1
    with:
      command: echo "Extracting"

  load:
    uses: shell.run@1
    with:
      command: echo "Loading"
    needs: [extract]
""",
    "tests/test_example.py": """\
from pathlib import Path

from dagfoundry.testing import PipelineTest

PIPELINES = Path(__file__).parents[1] / "pipelines"


def test_example_pipeline():
    pipeline = PipelineTest.load(PIPELINES / "example.yaml")
    pipeline.assert_dependency("extract", "load")
    pipeline.assert_schedule("@daily")
""",
}

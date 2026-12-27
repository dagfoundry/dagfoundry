"""Checks on finding an operation and registering callables."""

import pytest

from dagfoundry.registry.operations import (
    CallableRegistry,
    Operation,
    ReferenceProblem,
    ReferenceProblemKind,
    find_operation,
)

COPY_V1 = Operation("table.copy", 1)
COPY_V2 = Operation("table.copy", 2)
DROP_V1 = Operation("table.drop", 1)
CATALOG = (COPY_V1, COPY_V2, DROP_V1)
EVERY_REFERENCE = ("table.copy@1", "table.copy@2", "table.drop@1")


def test_a_reference_selects_the_exact_major_version() -> None:
    assert find_operation("table.copy@1", CATALOG) is COPY_V1
    assert find_operation("table.copy@2", CATALOG) is COPY_V2


@pytest.mark.parametrize(
    "uses",
    [
        "",
        "@",
        "@1",
        "table.copy",
        "table.copy@",
        "table.copy@v1",
        "table.copy@latest",
        "table.copy@1.0",
        "table.copy@-1",
        "table.copy@0",
        "table.copy@01",
        "table.copy@\N{SUPERSCRIPT ONE}",
        "table.copy@\N{ARABIC-INDIC DIGIT ONE}",
        "table.copy@1@2",
        "table.copy @1",
        " table.copy@1",
        "table.copy@1\n",
    ],
)
def test_a_malformed_reference_is_reported(uses: str) -> None:
    assert find_operation(uses, CATALOG) == ReferenceProblem(
        ReferenceProblemKind.MALFORMED, uses, EVERY_REFERENCE
    )


@pytest.mark.parametrize("uses", ["table.cpoy@1", "Table.copy@1", "table@1", "table.copy.fast@1"])
def test_an_unknown_operation_is_reported_with_every_reference(uses: str) -> None:
    assert find_operation(uses, CATALOG) == ReferenceProblem(
        ReferenceProblemKind.UNKNOWN_OPERATION, uses, EVERY_REFERENCE
    )


@pytest.mark.parametrize("version", ["3", "11", "9" * 5000])
def test_an_unknown_version_is_reported_with_the_versions_that_exist(version: str) -> None:
    uses = f"table.copy@{version}"
    assert find_operation(uses, CATALOG) == ReferenceProblem(
        ReferenceProblemKind.UNKNOWN_VERSION, uses, ("table.copy@1", "table.copy@2")
    )


def test_registered_callables_are_listed_by_name() -> None:
    callables = CallableRegistry()
    callables.register("load_orders", "customer_pipeline.tasks:Orders.load")
    callables.register("clean_orders", "customer_pipeline.tasks:clean_orders")
    assert callables.names() == ("clean_orders", "load_orders")
    assert callables.import_path("load_orders") == "customer_pipeline.tasks:Orders.load"


def test_a_name_cannot_be_registered_twice() -> None:
    callables = CallableRegistry()
    callables.register("clean_orders", "customer_pipeline.tasks:clean_orders")
    with pytest.raises(ValueError, match='"clean_orders" is already registered'):
        callables.register("clean_orders", "customer_pipeline.other:clean_orders")
    assert callables.import_path("clean_orders") == "customer_pipeline.tasks:clean_orders"


def test_registries_do_not_share_callables() -> None:
    CallableRegistry().register("clean_orders", "customer_pipeline.tasks:clean_orders")
    assert CallableRegistry().names() == ()


@pytest.mark.parametrize(
    "import_path",
    [
        "",
        ":",
        "customer_pipeline.tasks",
        "customer_pipeline.tasks:",
        ":clean_orders",
        "customer_pipeline.tasks:clean_orders:again",
        "customer_pipeline.tasks:clean_orders()",
        "customer_pipeline.tasks: clean_orders",
        "customer_pipeline..tasks:clean_orders",
        ".tasks:clean_orders",
        "customer_pipeline/tasks:clean_orders",
        "customer-pipeline.tasks:clean_orders",
    ],
)
def test_an_import_path_with_the_wrong_shape_is_refused(import_path: str) -> None:
    callables = CallableRegistry()
    with pytest.raises(ValueError, match='must look like "package.module:function"'):
        callables.register("clean_orders", import_path)
    assert callables.names() == ()

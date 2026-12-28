"""FLOW002 in the code that starts Flows, when the handlers are in another file."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from tests.flow_checker import IMPORTS, Checked, Checker

WORKER = """
orders = flows.workflow(type="order", initial_state="charge")

@orders.state("charge")
def charge(ctx):
    return transition("ship")

@orders.state("ship")
def ship(ctx):
    return complete()
"""
CLIENT = "from ferricstore import FlowClient\nclient = FlowClient.from_url('ferric://x')\n"


@pytest.fixture
def check(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Checker:
    return Checker(tmp_path, capsys)


def started_by(check: Checker, code: str, worker: str = WORKER) -> Checked:
    check.write("worker.py", IMPORTS + worker)
    check.write("shop.py", IMPORTS + CLIENT + textwrap.dedent(code))
    return check.files()


@pytest.mark.parametrize(
    ("code", "line", "state", "message", "fix"),
    [
        pytest.param(
            'orders = flows.workflow(type="order", initial_state="chrage")\norders.start("1")',
            "workflow(",
            "chrage",
            'Flows start in "chrage", which has no handler',
            'write "charge"',
            id="a workflow",
        ),
        pytest.param(
            'orders = flows.workflow(type="order")\norders.start("1")',
            "workflow(",
            "queued",
            'no initial_state is given, so Flows start in "queued", with no handler',
            'such as "charge"',
            id="a workflow without a first state",
        ),
        pytest.param(
            'orders = flows.workflow(type="order", initial_state="charge")\n'
            'orders.start("1", state="chrage")',
            "start(",
            "chrage",
            'this starts a Flow of type "order" in "chrage", which has no handler',
            'write "charge"',
            id="a start with its own state",
        ),
        pytest.param(
            'client.create("1", type="order", state="chrage")',
            "create(",
            "chrage",
            'this starts a Flow of type "order" in "chrage", which has no handler',
            'write "charge"',
            id="a client",
        ),
        pytest.param(
            'client.create("1", type="order")',
            "create(",
            "queued",
            'this starts a Flow of type "order" in "queued", which has no handler',
            'state="charge"',
            id="a client without a state",
        ),
        pytest.param(
            'def buy(client: FlowClient):\n    client.enqueue("1", type="order")',
            "enqueue(",
            "queued",
            'this starts a Flow of type "order" in "queued", which has no handler',
            'state="charge"',
            id="a client that a function gets",
        ),
        pytest.param(
            'flows.flow.create("1", type="order")',
            "create(",
            "queued",
            'this starts a Flow of type "order" in "queued", which has no handler',
            'state="charge"',
            id="the client of a workflow client",
        ),
    ],
)
def test_a_program_that_starts_flows_in_a_state_without_a_handler(
    check: Checker, code: str, line: str, state: str, message: str, fix: str
) -> None:
    result = started_by(check, code)
    diagnostic = result.only("FLOW002")
    assert (diagnostic["severity"], diagnostic["state"]) == ("error", state)
    assert diagnostic["message"] == message
    assert fix in diagnostic["fix"]
    shop = check.root / "shop.py"
    assert diagnostic["file"] == str(shop)
    assert line in shop.read_text(encoding="utf-8").splitlines()[diagnostic["line"] - 1]


@pytest.mark.parametrize(
    "code",
    [
        pytest.param(
            'flows.workflow(type="order", initial_state="charge").start("1")', id="a workflow"
        ),
        pytest.param('client.create("1", type="order", state="ship")', id="a client"),
        pytest.param('client.create("1", type="note", state="wriet")', id="another type"),
        pytest.param('orders = flows.workflow(type="order")', id="no Flow"),
        pytest.param(
            'orders = flows.workflow(type="order")\norders.start("1", state="ship")',
            id="each start names its state",
        ),
        pytest.param(
            'flows.workflow(type="order", initial_state="bank").start("1")  # flow: external',
            id="said",
        ),
        pytest.param(
            'client.create("1", type="order", state="bank")  # flow: external',
            id="said at a client",
        ),
        pytest.param(
            'client.create("1", type="order")  # flow: ignore FLOW002 a script moves it',
            id="kept quiet",
        ),
        pytest.param('client.create("1", type="order", **more)', id="with more options"),
        pytest.param(
            'from shop_database import table\ntable.create(type="order", state="new")',
            id="something else",
        ),
    ],
)
def test_a_program_that_starts_flows_where_they_are_handled(check: Checker, code: str) -> None:
    assert started_by(check, code).codes == []


def test_a_first_state_that_is_perhaps_wrong_is_a_warning(check: Checker) -> None:
    result = started_by(
        check,
        """
        def buy(fast, client):
            state = "charge"
            if fast:
                state = "chrage"
            client.create("1", type="order", state=state)
        """,
    )
    assert result.found == [("FLOW002", "warning", "chrage")]


def test_a_worker_that_starts_nothing_needs_no_first_state(check: Checker) -> None:
    worker = WORKER.replace(', initial_state="charge"', "")
    code = 'flows.workflow(type="order", initial_state="{}").start("1")'
    assert started_by(check, code.format("charge"), worker).codes == []
    wrong = started_by(check, code.format("chrage"), worker)
    assert wrong.found == [("FLOW002", "error", "chrage")]
    # Nothing comes to "charge" then.
    late = started_by(check, code.format("ship"), worker)
    assert late.found == [("FLOW004", "warning", "charge")]
    assert 'from "ship"' in late.only("FLOW004")["why"]


def test_one_wrong_start_is_told_once(check: Checker) -> None:
    result = check(
        CLIENT
        + """
orders = flows.workflow(type="order")

@orders.state("charge")
def charge(ctx):
    return complete()

client.create("1", type="order")
"""
    )
    assert result.found == [("FLOW002", "error", "queued")]


def test_each_wrong_start_of_another_program_is_told(check: Checker) -> None:
    result = started_by(
        check,
        """
        orders = flows.workflow(type="order")
        orders.start("1")
        client.create("2", type="order")
        orders.start("3", state="chrage")
        """,
    )
    assert [(d["line"], d["state"]) for d in result.data["diagnostics"]] == [
        (6, "queued"),
        (8, "queued"),
        (9, "chrage"),
    ]

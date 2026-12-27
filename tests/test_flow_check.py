"""What ``python -m ferricstore.check`` finds in workflow code, and what it must leave alone.

Each rule has code that breaks it and similar code that is right. The code that is right matters
most: whoever is told that correct code is wrong, a person or an AI, will break it.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from ferricstore.check.cli import main
from tests.documentation_examples import GUIDES, ROOT, guide_examples
from tests.flow_checker import IMPORTS, Checker

OWN_GUIDE = ROOT / "docs" / "check.md"


@pytest.fixture
def check(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Checker:
    return Checker(tmp_path, capsys)


# FLOW001: a state without a handler


def test_a_target_without_a_handler_is_an_error(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition("shipp")

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    # Only the typo is told, not that "ship" is never reached: that is the same mistake.
    diagnostic = result.only("FLOW001")
    assert result.exit_code == 1
    assert diagnostic["severity"] == "error"
    assert diagnostic["workflow"] == "order"
    assert diagnostic["state"] == "charge"
    assert diagnostic["line"] == 8
    assert '"shipp"' in diagnostic["message"]
    assert '"ship"' in diagnostic["fix"]
    # Whoever fixes it must also hear that a state may wait on purpose.
    assert "flow: external" in diagnostic["fix"]


def test_a_workflow_that_fits_together_is_silent(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            if ctx.payload["busy"]:
                return retry(error="busy")
            if ctx.payload["declined"]:
                return fail(error="declined")
            return transition("ship")

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    assert result.codes == []
    assert result.exit_code == 0
    assert result.data["workflows"] == 1
    assert result.goes_to() == {"charge": ["ship", "failed", "retry"], "ship": ["completed"]}


_WAITING = """
refunds = flows.workflow(type="refund", initial_state="ask")

@refunds.state("ask")
def ask(ctx):
    return transition("waiting")

@refunds.state("pay")
def pay(ctx):
    return complete()
"""


def test_a_state_that_a_signal_leaves_needs_no_handler(check: Checker) -> None:
    result = check(
        _WAITING
        + textwrap.dedent(
            """
            def approve(id):
                refunds.signal(id, signal="yes", if_state="waiting", transition_to="pay")
            """
        )
    )
    assert result.codes == []
    assert result.goes_to()["waiting"] == ["pay"]


def test_the_signal_may_come_from_another_file(check: Checker) -> None:
    check.write(
        "web.py",
        """
        def approve(client, id):
            client.signal(id, signal="yes", if_state=["waiting", "late"], transition_to="pay")
        """,
    )
    assert check(_WAITING).codes == []


def test_a_signal_for_another_state_does_not_help(check: Checker) -> None:
    result = check(
        _WAITING
        + textwrap.dedent(
            """
            def approve(id):
                refunds.signal(id, signal="yes", if_state="asked", transition_to="pay")
            """
        )
    )
    assert result.found == [("FLOW001", "error", "ask")]


def test_a_signal_that_cannot_be_read_makes_it_a_warning(check: Checker) -> None:
    result = check(
        _WAITING
        + textwrap.dedent(
            """
            def move(id, where, to):
                refunds.signal(id, signal="moved", if_state=where, transition_to=to)
            """
        )
    )
    assert result.found == [("FLOW001", "warning", "ask")]
    assert result.exit_code == 0


def test_a_general_signal_function_matters_only_for_the_states_it_may_get(check: Checker) -> None:
    check.write(
        "web.py",
        """
        def move(client, id, where, to):
            client.signal(id, signal="moved", if_state=where, transition_to=to)
        """,
    )
    # Nothing in the files names the state "waiting", so nothing gives it to that function.
    assert check(_WAITING).found == [("FLOW001", "error", "ask")]
    check.write("approve.py", """move(client, "refund-1", "waiting", "pay")""")
    assert check(_WAITING).found == [("FLOW001", "warning", "ask")]


def test_a_signal_of_a_client_to_a_state_that_nothing_handles(check: Checker) -> None:
    code = """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition("no_card")

        def new_card(client, id):
            client.signal(id, signal="card", if_state="no_card", transition_to="payment")
        """
    result = check(code)
    # It may be for a Flow of another program that has a state of this name.
    assert result.found == [("FLOW001", "warning", "no_card")]
    assert '"payment"' in result.data["diagnostics"][0]["message"]
    assert check(code.replace('"payment"', '"charge"')).codes == []
    other = """
        others = flows.workflow(type="other", initial_state="payment")

        @others.state("payment")
        def payment(ctx):
            return complete()
        """
    assert check(code + other).codes == []


def test_a_signal_of_a_workflow_to_a_state_without_a_handler(check: Checker) -> None:
    result = check(
        _WAITING
        + textwrap.dedent(
            """
            def approve(id):
                refunds.signal(id, signal="yes", if_state="waiting", transition_to="payy")
            """
        )
    )
    diagnostic = result.only("FLOW001")
    assert diagnostic["state"] == "waiting"
    assert '"payy"' in diagnostic["message"]


def test_external_states_are_named_on_the_command_line_or_in_the_code(check: Checker) -> None:
    # Where the Flow goes from "waiting" is not known, so nobody can say that "pay" is not reached.
    assert check(_WAITING).codes == ["FLOW001"]
    assert check(_WAITING, "--external", "waiting").codes == []
    commented = _WAITING.replace('"waiting")', '"waiting")  # flow: external')
    assert check(commented).codes == []


def test_a_state_that_a_loop_of_your_own_claims_has_a_handler(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition("ship")

        def robot(client):
            for job in client.claim_flows("order", state="ship", worker="robot"):
                client.complete_job(job)
        """
    )
    assert result.codes == []


@pytest.mark.parametrize("state", ["completed", "failed", "cancelled", "running"])
@pytest.mark.parametrize("call", ["return transition({})", "ctx.advance(to_state={})"])
def test_the_servers_refuse_a_move_to_one_of_their_own_states(
    check: Checker, state: str, call: str
) -> None:
    result = check(
        f"""
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            {call.format(repr(state))}
        """
    )
    diagnostic = result.only("FLOW001")
    assert diagnostic["severity"] == "error"
    assert "refuse" in diagnostic["message"]


def test_children_may_end_their_parent(check: Checker) -> None:
    result = check(
        """
        photos = flows.workflow(type="photo", initial_state="split")

        @photos.state("split")
        def split(ctx):
            ctx.wait_for_children(
                parts(ctx.payload), wait_state="resizing", success="publish", failure="failed"
            )

        @photos.state("publish")
        def publish(ctx):
            return complete()
        """
    )
    assert result.codes == []
    assert result.goes_to() == {
        "split": ["resizing"],
        "resizing": ["publish", "failed"],
        "publish": ["completed"],
    }


def test_children_that_lead_to_a_state_without_a_handler(check: Checker) -> None:
    result = check(
        """
        photos = flows.workflow(type="photo", initial_state="split")

        @photos.state("split")
        def split(ctx):
            ctx.wait_for_children([], wait_state="resizing", success="publish", failure="give_up")

        @photos.state("publish")
        def publish(ctx):
            return complete()
        """
    )
    assert '"give_up"' in result.only("FLOW001")["message"]


@pytest.mark.parametrize(
    ("options", "codes"),
    [
        ('on_child_failed="ignore"', []),
        ('on_child_failed="ignore", wait="all"', []),
        ('on_child_failed="fail_parent"', ["FLOW001"]),
        # When every child failed, there is no first one that went well.
        ('on_child_failed="ignore", wait="any"', ["FLOW001"]),
        ("on_child_failed=setting()", ["FLOW001"]),
        ('on_child_failed="ignore", wait=setting()', ["FLOW001"]),
    ],
)
def test_the_state_after_a_failed_child_counts_only_when_a_flow_can_come_there(
    check: Checker, options: str, codes: list[str]
) -> None:
    result = check(
        f"""
        photos = flows.workflow(type="photo", initial_state="split")

        @photos.state("split")
        def split(ctx):
            ctx.wait_for_children(
                [], wait_state="resizing", success="publish", failure="lost", {options}
            )

        @photos.state("publish")
        def publish(ctx):
            return complete()
        """
    )
    assert result.codes == codes


def test_success_and_failure_of_other_calls_are_no_states(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            metrics.count(success="yes", failure="no")
            return complete()
        """
    )
    assert result.codes == []


@pytest.mark.parametrize(
    ("imports", "call"),
    [
        ("from ferricstore import transition as go", 'go("shipp")'),
        ("import ferricstore", 'ferricstore.transition("shipp")'),
        ("import ferricstore as fs", 'fs.transition(to_state="shipp")'),
        ("from ferricstore.workflow import transition", 'transition("shipp")'),
        ("from ferricstore import *", 'transition("shipp")'),
        ("from ferricstore import Transition", 'Transition("shipp")'),
    ],
)
def test_every_way_to_import_transition(check: Checker, imports: str, call: str) -> None:
    result = check(
        f"""
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return {call}
        """,
        imports=f"{imports}\nfrom myapp import flows\n",
    )
    assert result.codes == ["FLOW001"]


@pytest.mark.parametrize(
    "call", ['ctx.flow.transition("shipp")', 'flows.flow.transition(ctx.id, to_state="shipp")']
)
def test_low_level_transitions_are_something_else(check: Checker, call: str) -> None:
    result = check(
        f"""
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            {call}

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    assert "FLOW001" not in result.codes


def test_a_transition_of_another_library_is_not_ours(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition("anything")
        """,
        imports="from statemachine import transition\nfrom myapp import flows\n",
    )
    assert result.codes == []


def test_names_of_states_may_be_constants(check: Checker) -> None:
    check.write(
        "names.py",
        """
        from enum import StrEnum

        CHARGE = "charge"

        class State(StrEnum):
            SHIP = "ship"
            BILL = "bill"
        """,
    )
    result = check(
        """
        from names import CHARGE, State
        PACK = "pack"
        orders = flows.workflow(type="order", initial_state=CHARGE)

        @orders.state(CHARGE)
        def charge(ctx):
            return transition(PACK)

        @orders.state("pack")
        def pack(ctx):
            return transition(State.SHIP)

        @orders.state(name=State.SHIP.value)
        def ship(ctx):
            return transition(State.BILL)
        """
    )
    diagnostic = result.only("FLOW001")
    assert (diagnostic["severity"], diagnostic["state"]) == ("error", "ship")
    assert '"bill"' in diagnostic["message"]


def test_handlers_may_be_in_other_files(check: Checker) -> None:
    check.write(
        "shop/flow.py",
        IMPORTS
        + textwrap.dedent(
            """
            orders = flows.workflow(type="order", initial_state="charge")

            @orders.state("charge")
            def charge(ctx):
                return transition("ship")
            """
        ),
    )
    check.write("shop/__init__.py", "")
    check.write(
        "shop/shipping.py",
        """
        from ferricstore import transition
        from .flow import orders

        @orders.state("ship")
        def ship(ctx):
            return transition("bill")
        """,
    )
    check.write(
        "billing.py",
        """
        import shop.flow as shop_flow
        from ferricstore import complete

        @shop_flow.orders.state("bill")
        def bill(ctx):
            return complete()
        """,
    )
    result = check.files()
    assert result.codes == []
    assert list(result.goes_to("order")) == ["charge", "ship", "bill"]


def test_two_programs_may_share_the_states_of_a_type(check: Checker) -> None:
    check.write(
        "cashier.py",
        IMPORTS
        + textwrap.dedent(
            """
            orders = flows.workflow(type="order", initial_state="charge")

            @orders.state("charge")
            def charge(ctx):
                return transition("ship")
            """
        ),
    )
    check.write(
        "packer.py",
        IMPORTS
        + textwrap.dedent(
            """
            packing = flows.workflow(type="order", initial_state="charge")

            @packing.state("ship")
            def ship(ctx):
                return complete()
            """
        ),
    )
    assert check.files().codes == []


def test_two_workflows_of_a_file_may_share_the_states_of_a_type(check: Checker) -> None:
    result = check(
        """
        charging = flows.workflow(type="order", initial_state="charge")
        shipping = flows.workflow(type="order", initial_state="charge")

        @charging.state("charge")
        def charge(ctx):
            return transition("ship")

        @shipping.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    assert result.codes == []


def test_two_functions_may_use_the_same_name_for_a_workflow(check: Checker) -> None:
    result = check(
        """
        def first():
            wf = flows.workflow(type="a", initial_state="one")
            @wf.state("one")
            def one(ctx): return transition("two")
            @wf.state("two")
            def two(ctx): return complete()

        def second():
            wf = flows.workflow(type="b", initial_state="other")
            @wf.state("other")
            def other(ctx): return complete()
        """
    )
    assert result.codes == []
    assert result.data["workflows"] == 2


def test_every_way_to_register_a_handler(check: Checker) -> None:
    result = check(
        """
        from ferricstore import FlowWorkflow

        def make():
            return flows.workflow(type="made", initial_state="one")

        class App:
            def __init__(self):
                self.jobs = flows.workflow(type="attribute", initial_state="one")

                @self.jobs.state("one")
                def one(ctx):
                    return transition("nowhere")

        annotated: FlowWorkflow = flows.workflow(type="annotated", initial_state="one")
        annotated.state("one")(lambda ctx: transition("two"))

        def two(ctx):
            return transition("nowhere")

        annotated.state("two")(two)
        made = make()

        @made.on("one")
        async def made_one(ctx):
            return transition("nowhere")
        """
    )
    assert [(d["workflow"], d["state"]) for d in result.data["diagnostics"]] == [
        ("attribute", "one"),
        ("annotated", "two"),
        ("made", "one"),
    ]


def test_handlers_with_names_that_cannot_be_read_make_it_a_warning(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition("ship")

        for name, handler in HANDLERS.items():
            orders.state(name)(handler)
        """
    )
    assert result.found == [("FLOW001", "warning", "charge")]


def test_a_function_that_is_told_where_to_go_is_followed(check: Checker) -> None:
    result = check(
        """
        trips = flows.workflow(type="trip", initial_state="flight")

        def book(ctx, kind, to_state, *, otherwise="undo"):
            try:
                ctx.step(name=kind, run=lambda: kind, to_state=to_state)
            except LookupError:
                return leave(otherwise)
            return None

        def leave(state):
            return transition(state)

        @trips.state("flight")
        def flight(ctx):
            return book(ctx, "flight", "hotel") or hotel(ctx)

        @trips.state("hotel")
        def hotel(ctx):
            return book(ctx, "hotel", to_state="done", otherwise="undo_flight") or done(ctx)

        @trips.state("done")
        def done(ctx):
            return complete()

        @trips.state("undo")
        def undo(ctx):
            return fail(error="sold out")
        """
    )
    # Only the hotel goes to "undo_flight": what one call gives counts for that call only.
    assert result.found == [("FLOW001", "error", "hotel")]
    assert result.goes_to() == {
        "flight": ["hotel", "undo"],
        "hotel": ["done", "undo_flight"],
        "undo_flight": [],
        "done": ["completed"],
        "undo": ["failed"],
    }
    assert result.data["unread"] == []


@pytest.mark.parametrize(
    ("make", "call"),
    [
        ("def go(ctx, state):\n    state = state.lower()", "go(ctx, 'SHIP')"),
        ("def go(ctx, *state):", "go(ctx, 'ship')"),
        ("def go(ctx, **state):", "go(ctx, state='ship')"),
        ("def go(ctx, state):", "go(ctx, *ctx.payload)"),
        ("def go(ctx, state=None):", "go(ctx, **ctx.payload)"),
        ("def go(ctx, state='ship'):", "go(ctx, **ctx.payload)"),
        ("def go(ctx, state=None):", "go(ctx)"),
        ("def go(ctx, state):", "go(ctx, ctx.payload)"),
    ],
)
def test_where_a_function_is_told_to_go_is_not_guessed(
    check: Checker, make: str, call: str
) -> None:
    result = check(
        f"""
orders = flows.workflow(type="order", initial_state="charge")

{make}
    return transition(state)

@orders.state("charge")
def charge(ctx):
    return {call}
"""
    )
    assert result.found == [("FLOW005", "warning", "charge")]


def test_functions_that_give_each_other_a_state_are_followed(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        def first(ctx, state):
            return second(ctx, state if ctx.payload else "help")

        def second(ctx, state):
            return first(ctx, state) if ctx.attempt else transition(state)

        @orders.state("charge")
        def charge(ctx):
            return first(ctx, "ship")

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    assert result.found == [("FLOW001", "error", "charge")]
    assert result.goes_to()["charge"] == ["ship", "help"]


def test_a_step_that_raises_does_not_move_the_flow(check: Checker) -> None:
    result = check(
        """
        trips = flows.workflow(type="trip", initial_state="flight")

        @trips.state("flight")
        def flight(ctx):
            try:
                ctx.step(name="flight", run=book, to_state="hotel")
            except LookupError:
                return transition("sorry")
            return hotel(ctx)

        @trips.state("hotel")
        def hotel(ctx):
            try:
                ctx.step(name="hotel", run=book, to_state="car")
                notify(ctx.id)
            except LookupError:
                return transition("undo_flight")
            return car(ctx)

        @trips.state("car")
        def car(ctx):
            try:
                return finish(ctx.step(name="car", run=book, to_state="done"))
            except LookupError:
                return transition("undo_hotel")

        def finish(ticket):
            return complete(result=ticket)

        @trips.state("sorry")
        @trips.state("undo_flight")
        @trips.state("undo_hotel")
        @trips.state("done")
        def end(ctx):
            return fail(error="sold out")
        """
    )
    graph = result.goes_to()
    # Only code after a step in the same ``try`` can fail when the Flow is in the next state.
    assert graph["flight"] == ["hotel", "sorry"]
    assert graph["hotel"] == ["car", "undo_flight"]
    assert sorted(graph["car"]) == ["done", "undo_flight", "undo_hotel"]
    assert "undo_hotel" in graph["done"]


def test_names_that_one_line_gives_together_are_read(check: Checker) -> None:
    result = check(
        """
        CHARGE, SHIP = "charge", "ship"
        [PACK, (LABEL, SEND)] = ["pack", ("label", "send")]
        orders = flows.workflow(type="order", initial_state=CHARGE)

        @orders.state(CHARGE)
        def charge(ctx):
            return transition(PACK)

        @orders.state(PACK)
        def pack(ctx):
            return transition(SHIP)
        """
    )
    assert result.found == [("FLOW001", "error", "pack")]
    assert result.goes_to() == {"charge": ["pack"], "pack": ["ship"], "ship": []}
    assert result.data["unread"] == []


@pytest.mark.parametrize(
    "names",
    [
        'CHARGE, *REST = "charge", "ship"',
        'CHARGE, SHIP = "charge ship".split()',
        'CHARGE, SHIP = "charge", *OTHERS',
        'CHARGE, SHIP = "charge", "ship"\nCHARGE, SHIP = SHIP, CHARGE',
    ],
)
def test_names_that_one_line_gives_together_are_not_guessed(check: Checker, names: str) -> None:
    result = check(
        names
        + """
orders = flows.workflow(type="order", initial_state="charge")

@orders.state("charge")
def charge(ctx):
    return transition(CHARGE)
"""
    )
    assert result.found == [("FLOW005", "warning", "charge")]


def test_handlers_that_a_function_adds_are_found(check: Checker) -> None:
    result = check(
        """
        def add_shipping(workflow):
            @workflow.state("ship")
            def ship(ctx):
                return complete()

        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition("ship")

        add_shipping(orders)
        """
    )
    assert result.codes == []


PARTS = {
    "shop/__init__.py": "",
    "shop/main.py": """
        from ferricstore import WorkflowClient
        from shop import cashier, packer

        def build(client):
            orders = client.workflow(type="order", initial_state="charge")
            cashier.register(orders, limit=3)
            packer.Packer().register(workflow=orders)
            return orders
        """,
    "shop/cashier.py": """
        from ferricstore import complete, transition

        def register(orders, limit):
            add_refund(orders)

            @orders.state("charge")
            def charge(ctx):
                return transition("pack") if ctx.payload else transition("refund")

        def add_refund(flow):
            @flow.state("refund")
            def refund(ctx):
                return complete()
        """,
    "shop/packer.py": """
        from ferricstore import complete, transition

        class Packer:
            def register(self, workflow):
                @workflow.state("pack")
                def pack(ctx):
                    return transition("ship")

                @workflow.state("ship")
                def ship(ctx):
                    return complete()
        """,
}


def test_a_workflow_may_be_given_to_functions_that_add_handlers(check: Checker) -> None:
    for name, code in PARTS.items():
        check.write(name, code)
    result = check.files()
    assert result.codes == []
    assert result.data["not_checked"] == 0
    assert result.goes_to() == {
        "charge": ["pack", "refund"],
        "pack": ["ship"],
        "ship": ["completed"],
        "refund": ["completed"],
    }


def test_a_mistake_in_a_part_of_a_workflow_is_an_error(check: Checker) -> None:
    for name, code in PARTS.items():
        check.write(name, code.replace('transition("ship")', 'transition("shipp")'))
    diagnostic = check.files().only("FLOW001")
    assert diagnostic["severity"] == "error"
    assert diagnostic["workflow"] == "order"
    assert diagnostic["file"].endswith("packer.py")


def test_a_function_may_add_handlers_to_several_workflows(check: Checker) -> None:
    result = check(
        """
        def add_end(workflow):
            @workflow.state("end")
            def end(ctx):
                return complete()

        orders = flows.workflow(type="order", initial_state="charge")
        refunds = flows.workflow(type="refund", initial_state="end")
        for workflow in (orders, refunds):
            print(workflow)
        add_end(orders)
        add_end(refunds)

        @orders.state("charge")
        def charge(ctx):
            return transition("end")
        """
    )
    assert result.codes == []
    assert result.goes_to("order") == {"charge": ["end"], "end": ["completed"]}
    assert result.goes_to("refund") == {"end": ["completed"]}


# Classes


def test_a_class_with_a_missing_state(check: Checker) -> None:
    result = check(
        """
        from ferricstore import Workflow, state

        class Signup(Workflow):
            type = "signup"
            initial_state = "create"

            @state("create")
            async def create(self, ctx):
                return transition("hello")
        """
    )
    diagnostic = result.only("FLOW001")
    assert (diagnostic["workflow"], diagnostic["state"]) == ("signup", "create")


def test_a_class_has_the_states_of_its_bases(check: Checker) -> None:
    check.write(
        "base.py",
        """
        from ferricstore import Workflow, complete, state, transition

        class Base(Workflow):
            initial_state = "one"

            @state("one")
            def one(self, ctx):
                return transition("two")

            @state("three")
            def three(self, ctx):
                return complete()
        """,
    )
    result = check(
        """
        from base import Base
        from ferricstore import state

        class Special(Base):
            type = "special"

            @state("two")
            def two(self, ctx):
                return transition("three")
        """
    )
    # "Base" is not told that it has no "two": the class that is used has one.
    assert result.codes == []
    assert result.data["workflows"] == 1


def test_a_class_with_a_base_that_cannot_be_read_gets_warnings_only(check: Checker) -> None:
    result = check(
        """
        from ferricstore import state
        from somewhere import CompanyWorkflow

        class Special(CompanyWorkflow):
            @state("one")
            def one(self, ctx):
                return transition("two")
        """
    )
    assert result.found == [("FLOW001", "warning", "one")]


@pytest.mark.parametrize("sender", ["subs", "client"])
def test_a_signal_to_a_state_of_the_server_is_an_error(check: Checker, sender: str) -> None:
    result = check(
        f"""
        subs = flows.workflow(type="subscription", initial_state="charge")

        def cancel(client, subscription_id):
            {sender}.signal(
                subscription_id,
                signal="cancel",
                if_state=["wait_month", "awaiting_card"],
                transition_to="cancelled",
            )

        @subs.state("charge")
        def charge(ctx):
            return transition("wait_month")

        @subs.state("cancelled")
        def cancelled(ctx):
            return complete()
        """
    )
    assert result.found == [
        ("FLOW001", "error", "wait_month"),
        ("FLOW004", "warning", "cancelled"),
    ]
    assert "refuses" in result.data["diagnostics"][0]["message"]


@pytest.mark.parametrize(
    ("states", "found"),
    [
        ("list(WAITING)", True),
        ("sorted(set(WAITING))", True),
        ('[*WAITING, "charge"]', True),
        ("WAITING", True),
        ("list(anything)", False),
        ("[*anything]", False),
        ('list("wait")', False),
        ("list(WAITING, key=len)", False),
        ("mine(WAITING)", False),
    ],
)
def test_the_states_that_a_signal_leaves_may_be_a_list_of_a_list(
    check: Checker, states: str, found: bool
) -> None:
    result = check(
        f"""
        from somewhere import anything, mine

        WAITING = ("wait", "wait_card")
        subs = flows.workflow(type="subscription", initial_state="charge")
        flows.signal("a", signal="cancel", if_state={states}, transition_to="cancelled")

        @subs.state("charge")
        def charge(ctx):
            return transition("wait")  # flow: external
        """
    )
    assert result.found == ([("FLOW001", "error", "wait")] if found else [])


def test_a_name_that_may_be_one_of_the_server_is_a_warning(check: Checker) -> None:
    result = check(
        """
        ENDS = {"yes": "done", "no": "completed"}
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition(ENDS[ctx.payload])

        @orders.state("done")
        def done(ctx):
            return complete()
        """
    )
    assert result.found == [("FLOW001", "warning", "charge")]


def test_a_wait_with_a_time_limit_needs_a_handler(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="review")

        @orders.state("review")
        def review(ctx):
            return transition("waiting", run_at_ms=ctx.payload["deadline"])
        """
    )
    diagnostic = result.only("FLOW001")
    assert "when the time has come" in diagnostic["fix"]
    assert "external" not in diagnostic["fix"]


# FLOW002: the state a Flow starts in


def test_a_first_state_without_a_handler(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="chrage")

        @orders.state("charge")
        def charge(ctx):
            return complete()
        """
    )
    diagnostic = result.only("FLOW002")
    assert (diagnostic["severity"], diagnostic["line"]) == ("error", 4)
    assert '"charge"' in diagnostic["fix"]


def test_a_flow_starts_in_queued_when_nothing_is_said(check: Checker) -> None:
    code = """
        orders = flows.workflow(type="order")

        @orders.state("{}")
        def first(ctx):
            return complete()
        """
    assert '"queued"' in check(code.format("charge")).only("FLOW002")["message"]
    assert check(code.format("queued")).codes == []


def test_an_async_workflow_starts_in_the_first_of_its_states(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", states=["charge", "ship"], workers=4)

        @orders.state("charge")
        async def charge(ctx):
            return transition("ship")

        @orders.state("ship")
        async def ship(ctx):
            return complete()
        """
    )
    assert result.codes == []


def test_a_first_state_may_wait_for_a_signal(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="unpaid")

        @orders.state("ship")
        def ship(ctx):
            return complete()

        def paid(id):
            orders.signal(id, signal="paid", if_state="unpaid", transition_to="ship")
        """
    )
    assert result.codes == []


def test_a_start_may_name_the_first_state(check: Checker) -> None:
    code = """
        orders = flows.workflow(type="order")

        @orders.state("charge")
        def charge(ctx):
            return complete()

        orders.start("order-1", state="charge")
        """
    assert check(code).codes == []
    # One of the two still starts in "queued".
    assert check(code + '\n        orders.start("order-2")\n').codes == ["FLOW002"]


def test_a_program_that_only_starts_flows_needs_no_handlers(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")
        orders.start("order-1")
        """
    )
    assert result.codes == []
    assert result.data["workflows"] == 0


def test_children_start_in_queued_whatever_the_workflow_says(check: Checker) -> None:
    code = """
        from ferricstore import ChildSpec

        SCENE = "scene"
        films = flows.workflow(type="film", initial_state="start")
        scenes = flows.workflow(type=SCENE, initial_state="render")

        @films.state("start")
        def start(ctx):
            ctx.wait_for_children(
                [ChildSpec(f"{ctx.id}:{name}", SCENE) for name in ctx.payload],
                wait_state="rendering",
                success="join",
                failure="join",
            )

        @films.state("join")
        def join(ctx):
            return complete()

        @scenes.state("render")
        def render(ctx):
            return complete()
        """
    result = check(code)
    diagnostic = result.only("FLOW002")
    assert (diagnostic["severity"], diagnostic["workflow"]) == ("error", "scene")
    assert diagnostic["state"] == "queued"
    assert "children" in diagnostic["message"]
    assert "initial_state" in diagnostic["fix"]
    # A handler for it, or one for both ways to start, is right.
    assert check(code.replace('"render"', '"queued"')).found == []
    one = '        @scenes.state("render")\n'
    assert check(code.replace(one, one + one.replace("render", "queued"))).found == []


def test_children_of_a_type_that_is_not_known_are_left_alone(check: Checker) -> None:
    result = check(
        """
        from ferricstore import ChildSpec

        films = flows.workflow(type="film", initial_state="start")
        scenes = flows.workflow(type="scene", initial_state="render")

        @films.state("start")
        def start(ctx):
            ctx.wait_for_children(
                [ChildSpec("a", ctx.payload), ChildSpec("b", "sound")],
                wait_state="rendering",
                success="join",
                failure="join",
            )

        @films.state("join")
        def join(ctx):
            return complete()

        @scenes.state("render")
        def render(ctx):
            return complete()
        """
    )
    assert result.found == []


# FLOW003: no way to an end


def test_a_loop_that_never_waits_is_an_error(check: Checker) -> None:
    result = check(
        """
        agent = flows.workflow(type="agent", initial_state="begin")

        @agent.state("begin")
        def begin(ctx):
            return transition("think")

        @agent.state("think")
        def think(ctx):
            return transition("act")

        @agent.state("act")
        def act(ctx):
            return transition("think")
        """
    )
    # One loop, one message, and none about "begin", which only leads there.
    diagnostic = result.only("FLOW003")
    assert (diagnostic["severity"], diagnostic["state"]) == ("error", "think")
    assert '"act"' in diagnostic["message"]


def test_a_loop_that_waits_may_be_meant(check: Checker) -> None:
    result = check(
        """
        subscriptions = flows.workflow(type="subscription", initial_state="bill")

        @subscriptions.state("bill")
        def bill(ctx):
            return transition("bill", run_at_ms=next_month())
        """
    )
    assert result.found == [("FLOW003", "warning", "bill")]
    assert result.exit_code == 0


@pytest.mark.parametrize(
    "way_out",
    [
        "return complete()",
        "return fail(error='no')",
        "return retry(error='later')",
        "raise ValueError('no')",
        "return {'done': True}",
        "return",
        "return decide_elsewhere(ctx)",
        "return transition(ctx.payload['next'])",
        "ctx.flow.complete()",
        "return transition('waiting_for_somebody')  # flow: external",
    ],
)
def test_a_loop_with_a_way_out(check: Checker, way_out: str) -> None:
    result = check(
        f"""
        agent = flows.workflow(type="agent", initial_state="think")

        @agent.state("think")
        def think(ctx):
            if ctx.payload["done"]:
                {way_out}
            return transition("think")
        """
    )
    assert "FLOW003" not in result.codes


def test_a_decorator_of_your_own_may_be_the_way_out(check: Checker) -> None:
    code = """
        polls = flows.workflow(type="poll", initial_state="ask")

        @polls.state("ask")
        @at_most(3)
        def ask(ctx):
            return transition("look")

        @polls.state("look")
        def look(ctx):
            return transition("ask")
        """
    own = """
        def at_most(times):
            def wrap(handler):
                return lambda ctx: complete() if ctx.payload > times else handler(ctx)
            return wrap
        """
    assert check(own + code).codes == []
    assert check(code, imports=IMPORTS + "from limits import at_most\n").codes == []


def test_a_decorator_that_makes_no_outcome_adds_no_way(check: Checker) -> None:
    result = check(
        """
        def logged(handler):
            def inner(ctx):
                print(ctx.id)
                return handler(ctx)
            return inner

        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        @logged
        def charge(ctx):
            return transition("shipp")
        """
    )
    assert result.found == [("FLOW001", "error", "charge")]
    assert result.data["not_checked"] == 0


def test_a_decorator_above_the_state_changes_nothing(check: Checker) -> None:
    result = check(
        """
        polls = flows.workflow(type="poll", initial_state="ask")

        @print
        @polls.state("ask")
        def ask(ctx):
            return transition("ask")
        """
    )
    result.only("FLOW003")


def test_a_signal_is_a_way_out_of_a_loop(check: Checker) -> None:
    result = check(
        """
        agent = flows.workflow(type="agent", initial_state="think")

        @agent.state("think")
        def think(ctx):
            return transition("think")

        @agent.state("stop")
        def stop(ctx):
            return complete()

        def end(id):
            agent.signal(id, signal="end", if_state="think", transition_to="stop")
        """
    )
    assert result.codes == []


# FLOW004: a state that is never reached


@pytest.mark.parametrize(
    ("target", "codes"),
    [
        # Without a state it starts in "queued", whatever the workflow says.
        ('{"type": "order"}', []),
        ('dict(type="order")', []),
        ('{"type": "order", **more}', []),
        ('{"type": "other"}', ["FLOW004"]),
        ('{"type": "order", "state": "charge"}', ["FLOW004"]),
        ("target", []),
    ],
)
def test_a_schedule_starts_flows(check: Checker, target: str, codes: list[str]) -> None:
    result = check(
        f"""
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return complete()

        @orders.state("queued")
        def queued(ctx):
            return complete()

        target = {{"type": "order"}}
        target["state"] = "queued"
        flows.flow.schedule_create("nightly", every_ms=1000, target={target})
        """
    )
    assert result.codes == codes


def test_a_state_that_nothing_leads_to(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return complete()

        @orders.state("pack")
        def pack(ctx):
            return transition("ship")

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    # "ship" is not reached because "pack" is not: that is told once.
    assert result.found == [("FLOW004", "warning", "pack")]
    assert result.exit_code == 0


def test_the_steps_of_another_workflow_say_nothing_about_this_one(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")
        trips = flows.workflow(type="trip", initial_state="flight")

        @orders.state("charge")
        def charge(ctx):
            return complete()

        @orders.state("invoice")
        def invoice(ctx):
            return complete()

        @trips.state("flight")
        def flight(ctx):
            ctx.advance(to_state="hotel")
            return hotel(ctx)

        @trips.state("hotel")
        def hotel(ctx):
            return complete()
        """
    )
    assert result.found == [("FLOW004", "warning", "invoice")]


@pytest.mark.parametrize(
    "more",
    [
        'flows.install_policy("order", retry_policy=RetryPolicy(exhausted_to="help"))',
        'flows.signal("order-1", signal="s", if_state="charge", transition_to="help")',
        'flows.signal("order-1", signal="s", if_state="charge", transition_to=anywhere)',
        'orders.start_and_claim("order-1", initial_state="help", worker="w")',
        'flows.flow.create("order-1", type="order", state="help")',
        'flows.flow.schedule_create("s", every_ms=9, target={"type": "order", "state": "help"})',
        'flows.flow.transition("order-1", from_state="charge", to_state="help")',
    ],
)
def test_the_other_ways_into_a_state(check: Checker, more: str) -> None:
    imports = "from app import flows, orders\nfrom ferricstore import RetryPolicy\n"
    check.write("more.py", f"{imports}{more}\n")
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return complete()

        @orders.state("help")
        def help_out(ctx):
            return complete()
        """
    )
    assert result.codes == []


def test_used_up_retries_lead_to_a_state(check: Checker) -> None:
    result = check(
        """
        from ferricstore import RetryPolicy
        patient = RetryPolicy(max_retries=9, exhausted_to="ask_somebody")
        orders = flows.workflow(type="order", initial_state="charge", retry_policy=patient)

        @orders.state("charge")
        def charge(ctx):
            return transition("ship")

        @orders.state("ship", retry=RetryPolicy(exhausted_to="lost"))
        def ship(ctx):
            return complete()

        @orders.state("lost")
        def lost(ctx):
            return complete()
        """
    )
    # "ask_somebody" has no handler, as the guide about retries advises.
    assert result.codes == []
    assert result.goes_to()["charge"] == ["ship", "ask_somebody"]
    assert result.goes_to()["ship"] == ["lost", "completed"]


def test_a_child_starts_in_queued(check: Checker) -> None:
    result = check(
        """
        from ferricstore import ChildSpec
        parts = flows.workflow(type="part", initial_state="begin")

        @parts.state("begin")
        def begin(ctx):
            return complete()

        @parts.state("queued")
        def queued(ctx):
            return complete()

        ChildSpec("part-1", "part")
        """
    )
    assert result.codes == []


def test_a_helper_may_choose_the_next_state(check: Checker) -> None:
    check.write(
        "choose.py",
        """
        from ferricstore import transition

        def by_size(ctx):
            return transition("large") if ctx.payload["size"] > 9 else transition("small")
        """,
    )
    result = check(
        """
        from choose import by_size
        parcels = flows.workflow(type="parcel", initial_state="measure")

        @parcels.state("measure")
        def measure(ctx):
            choice = by_size(ctx)
            return choice

        @parcels.state("large")
        def large(ctx):
            return complete()

        @parcels.state("small")
        def small(ctx):
            return complete()

        @parcels.state("medium")
        def medium(ctx):
            return complete()
        """
    )
    assert result.found == [("FLOW004", "warning", "medium")]
    assert result.goes_to()["measure"] == ["large", "small"]


@pytest.mark.parametrize(
    ("answer", "ways"),
    [
        ('{"yes": transition("ship"), "no": complete()}[ctx.payload]', ["ship", "completed"]),
        ("table[ctx.payload]", ["ship", "completed"]),
        ("TABLE[ctx.payload]", ["ship", "completed"]),
        ("TABLE.get(ctx.payload, retry())", None),
        ("made[0]", None),
        ('audit(ctx, transition("ship"))', None),
        ("audit(ctx, table)", None),
        ('traced(transition("ship"))', None),
    ],
)
def test_an_outcome_may_take_a_way_around(
    check: Checker, answer: str, ways: list[str] | None
) -> None:
    result = check(
        f"""
        from tracing import traced
        TABLE = {{"yes": transition("ship"), "no": complete()}}
        orders = flows.workflow(type="order", initial_state="charge")

        def audit(ctx, outcome):
            print(ctx.id)
            return outcome

        @orders.state("charge")
        def charge(ctx):
            table = {{"yes": transition("ship"), "no": complete()}}
            made = []
            made.append(transition("ship"))
            return {answer}

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    assert result.codes == []
    if ways is not None:
        assert result.goes_to()["charge"] == ways


@pytest.mark.parametrize("name", ["suppress", "contextlib.suppress"])
def test_a_loop_ends_with_the_error_that_is_left_out(check: Checker, name: str) -> None:
    result = check(
        f"""
        import contextlib
        from contextlib import suppress
        from queue import Empty

        mails = flows.workflow(type="mail", initial_state="send")

        @mails.state("send")
        def send(ctx):
            with {name}(Empty):
                while True:
                    print(box.get_nowait())
        """
    )
    assert result.codes == []
    assert result.goes_to()["send"] == ["completed"]


def test_a_with_may_go_on_after_an_error(check: Checker) -> None:
    result = check(
        """
        from contextlib import suppress
        polls = flows.workflow(type="poll", initial_state="ask")

        @polls.state("ask")
        def ask(ctx):
            with suppress(ValueError):
                ctx.step(name="look", run=ctx.look, to_state="seen")
                return transition("ask", payload=int(ctx.payload))
            return transition("done")

        @polls.state("seen")
        def seen(ctx):
            with ctx.lock:
                return transition("ask")

        @polls.state("done")
        def done(ctx):
            return complete()
        """
    )
    assert result.codes == []
    ways = result.goes_to()
    assert ways["ask"] == ["seen", "done"]
    assert ways["seen"] == ["ask", "done"]


def test_a_helper_that_cannot_be_read_silences_the_rule(check: Checker) -> None:
    result = check(
        """
        from elsewhere import choose
        parcels = flows.workflow(type="parcel", initial_state="measure")

        @parcels.state("measure")
        def measure(ctx):
            return choose(ctx)

        @parcels.state("large")
        def large(ctx):
            return complete()
        """
    )
    assert result.codes == []
    assert result.data["not_checked"] == 1


def test_what_cannot_be_read_counts_once(check: Checker) -> None:
    result = check(
        """
        from elsewhere import choose, number
        parcels = flows.workflow(type="parcel", initial_state="measure")
        seen = []

        @parcels.state("measure")
        def measure(ctx):
            seen.append(number(ctx))
            return choose(ctx)
        """
    )
    assert result.data["not_checked"] == 1


@pytest.mark.parametrize("state", ["completed", "failed", "cancelled", "running"])
def test_a_handler_for_a_state_of_the_server_never_runs(check: Checker, state: str) -> None:
    result = check(
        f"""
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return complete()

        @orders.state("{state}")
        def clean_up(ctx):
            return complete()
        """
    )
    diagnostic = result.only("FLOW004")
    assert diagnostic["severity"] == "warning"
    assert "never runs" in diagnostic["message"]


# FLOW005: a target that cannot be read


def test_a_target_that_is_computed(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition(ctx.payload["next"])

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    assert result.found == [("FLOW005", "warning", "charge")]
    assert result.data["not_checked"] == 1


def test_a_target_from_a_few_names_can_be_read(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            target = "ship" if ctx.payload["paid"] else "remind"
            return transition(target)

        @orders.state("ship")
        def ship(ctx):
            return transition("done" if ctx.payload["small"] else "ship")

        @orders.state("remind")
        def remind(ctx):
            return complete()
        """
    )
    assert '"done"' in result.only("FLOW001")["message"]


@pytest.mark.parametrize(
    "target",
    [
        "NEXT[ctx.payload]",
        'NEXT["paid"]',
        "NEXT.get(ctx.payload)",
        'NEXT.get(ctx.payload, "ship")',
        "choose(ctx)",
        "ORDER[1]",
    ],
)
def test_a_target_from_a_table_or_a_function_can_be_read(check: Checker, target: str) -> None:
    code = f"""
        NEXT = {{"paid": "ship", "new": "ship"}}
        ORDER = ["charge", "ship"]
        orders = flows.workflow(type="order", initial_state="charge")

        def choose(ctx):
            if ctx.payload:
                return "ship"
            return NEXT["new"]

        @orders.state("charge")
        def charge(ctx):
            return transition({target})

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    result = check(code)
    assert result.codes == []
    assert result.goes_to()["charge"] == ["ship"]
    # The table may be changed while the program runs, so what it leads to is not sure.
    assert check(code.replace('"new": "ship"', '"new": "bill"')).exit_code == 0


def test_a_table_that_cannot_be_read(check: Checker) -> None:
    result = check(
        """
        NEXT = {"paid": "ship", **more}
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition(NEXT[ctx.payload] if ctx.payload else NEXT["late"])
        """
    )
    assert result.codes == ["FLOW005"]


def test_a_variable_with_several_values_gives_no_error(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            text = "not a state"
            print(text)
            text = "charge"
            if ctx.payload:
                return complete()
            return transition(text)
        """
    )
    assert "error" not in [d["severity"] for d in result.data["diagnostics"]]


# FLOW006: an outcome that is not returned


def test_a_forgotten_return(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            transition("ship")

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    # Again one message: that "ship" is never reached follows from it.
    diagnostic = result.only("FLOW006")
    assert (diagnostic["severity"], diagnostic["line"]) == ("error", 8)
    assert 'return transition("ship")' in diagnostic["fix"]
    assert result.goes_to()["charge"] == ["completed"]


def test_a_forgotten_return_before_another_handler(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            ctx.advance(to_state="ship")
            ship(ctx)

        @orders.state("ship")
        def ship(ctx):
            return transition("bill")

        @orders.state("bill")
        def bill(ctx):
            return complete()
        """
    )
    assert "return ship(ctx)" in result.only("FLOW006")["fix"]


def test_a_helper_whose_answer_is_left_out_may_be_meant(check: Checker) -> None:
    # It has other work to do, and the handler returns an answer of its own.
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        def tell(ctx):
            print(ctx.id)
            return transition("ship")

        @orders.state("charge")
        def charge(ctx):
            tell(ctx)
            return transition("ship")

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    assert result.found == [("FLOW006", "warning", "charge")]
    assert result.exit_code == 0


def test_a_helper_that_returns_nothing_of_interest_may_be_called(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        def note(ctx):
            print(ctx.id)
            return True

        @orders.state("charge")
        def charge(ctx):
            note(ctx)
            ctx.client.transition(ctx.id, to_state="ship")
            outcome = complete()
            return outcome
        """
    )
    assert result.codes == []


# Steps


def test_steps_are_followed(check: Checker) -> None:
    result = check(
        """
        trips = flows.workflow(type="trip", initial_state="flight")

        @trips.state("flight")
        def flight(ctx):
            ctx.step(name="flight", run=lambda: book("flight"), to_state="hotel")
            return hotel(ctx)

        @trips.state("hotel")
        def hotel(ctx):
            ticket = ctx.step(name="hotel", run=lambda: book("hotel"), to_state="confirm")
            return confirm(ctx)

        @trips.state("confirm")
        def confirm(ctx):
            return complete(result=[ctx.value("flight"), ctx.value("hotel")])
        """
    )
    assert result.codes == []
    assert result.goes_to() == {
        "flight": ["hotel"],
        "hotel": ["confirm"],
        "confirm": ["completed"],
    }


def test_a_step_to_a_state_without_a_handler(check: Checker) -> None:
    result = check(
        """
        trips = flows.workflow(type="trip", initial_state="flight")

        @trips.state("flight")
        async def flight(ctx):
            if ctx.payload["fly"]:
                await ctx.step(name="flight", run=book, to_state="booked")
            return complete()
        """
    )
    diagnostic = result.only("FLOW001")
    assert "dies" in diagnostic["why"]
    assert result.goes_to() == {"flight": ["booked", "completed"], "booked": ["completed"]}
    # Nothing waits there, so the way for a state that waits would only hide it.
    assert "flow: external" not in diagnostic["fix"]
    assert "what comes after this line" in diagnostic["fix"]


def test_steps_in_loops_and_in_try(check: Checker) -> None:
    result = check(
        """
        trips = flows.workflow(type="trip", initial_state="a")

        @trips.state("a")
        def a(ctx):
            try:
                for place in ctx.payload:
                    ctx.advance(to_state="b")
                    if place == "home":
                        break
                    with timer():
                        ctx.advance(to_state="c")
            except OSError:
                return transition("d")
            finally:
                print("done")
            while True:
                if ctx.payload:
                    return complete()

        @trips.state("b")
        def b(ctx): return complete()

        @trips.state("c")
        def c(ctx): return complete()

        @trips.state("d")
        def d(ctx): return complete()
        """
    )
    assert result.codes == []
    assert result.goes_to() == {
        "a": ["b", "d", "completed"],
        "b": ["c", "d", "completed"],
        "c": ["b", "d", "completed"],
        "d": ["completed"],
    }


def test_a_match_with_a_case_for_the_rest_leaves_nothing_over(check: Checker) -> None:
    code = """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            match ctx.payload:
                case "paid":
                    return transition("ship")
                case {}:
                    return fail(error="declined")

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    assert check(code.format("_")).goes_to()["charge"] == ["ship", "failed"]
    assert check(code.format("_ if late()")).goes_to()["charge"] == ["ship", "completed", "failed"]


def test_functions_in_a_handler_use_its_flow(check: Checker) -> None:
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(job):
            def book(name):
                job.step(name=name, run=print, to_state="ship")
            book("card")
            return ship(job)

        @orders.state("ship")
        def ship(job):
            return complete()
        """
    )
    assert result.codes == []
    assert result.goes_to() == {"charge": ["ship"], "ship": ["completed"]}


def test_methods_of_a_class_are_followed(check: Checker) -> None:
    result = check(
        """
        from ferricstore import Workflow, state

        class Agent(Workflow):
            type = "agent"
            initial_state = "think"

            @state("think")
            def think(self, ctx):
                return self.after(ctx, plan=1) or complete()

            def after(self, ctx, plan):
                if plan:
                    ctx.advance(to_state="act")
                    return self.act(ctx)
                return fail(error="no plan")

            @state("act")
            def act(self, ctx):
                return transition("think")
        """
    )
    assert result.codes == []
    assert result.goes_to() == {
        "think": ["act", "failed"],
        "act": ["think"],
    }


_SHIP = """
orders = flows.workflow(type="order", initial_state="charge")

@orders.state("charge")
def charge(ctx):
    {body}

@orders.state("ship")
def ship(ctx):
    return complete()
"""


def test_a_handler_that_goes_through_very_many_functions_is_not_guessed_at(check: Checker) -> None:
    steps = [f"def step{number}(ctx):\n    return step{number + 1}(ctx)" for number in range(60)]
    last = 'def step60(ctx):\n    return transition("ship")'
    code = "\n".join([*steps, last]) + _SHIP.format(body="return step0(ctx)")
    result = check(code)
    assert result.codes == []
    assert [place["what"] for place in result.data["unread"]] == ["what this returns"]


def test_a_function_that_only_comes_back_to_itself_is_not_guessed_at(check: Checker) -> None:
    # Another function is what runs, or there is a mistake that has nothing to do with states.
    helper = "def step{}(ctx):\n    return step{}(ctx) if ctx.payload else step{}(ctx)\n"
    helpers = "".join(helper.format(n, (n + 1) % 20, (n + 7) % 20) for n in range(20))
    result = check(helpers + _SHIP.format(body="return step0(ctx)"))
    assert result.codes == []
    assert len(result.data["unread"]) == 1


@pytest.mark.parametrize(
    "body",
    [
        "return first(ctx)",
        "return second(ctx)",
        "second(ctx); return first(ctx)",
        'return longer(ctx, "a")',
        'return deeper(ctx, "a")',
    ],
)
def test_functions_that_call_each_other_leave_nothing_unread(check: Checker, body: str) -> None:
    functions = """
def first(ctx):
    return transition("ship") if ctx.payload is None else second(ctx)

def second(ctx):
    return first(ctx)

def longer(ctx, text):
    if ctx.payload is None:
        return transition("ship")
    return longer(ctx, text + "x")

def deeper(ctx, text):
    if ctx.payload is None:
        return transition("ship")
    return through(ctx, text + "y")

def through(ctx, text):
    return deeper(ctx, text + "x")
"""
    result = check(functions + _SHIP.format(body=body))
    assert result.goes_to()["charge"] == ["ship"]
    assert result.data["unread"] == []


# Comments that change what is told


_TYPO = """
orders = flows.workflow(type="order", initial_state="charge")

@orders.state("charge")
def charge(ctx):
    return transition(
        "shipp",
    ){}
"""


def test_one_rule_can_be_ignored_on_one_line(check: Checker) -> None:
    result = check(_TYPO.format("  # flow: ignore FLOW001"))
    assert result.codes == []
    assert result.exit_code == 0
    assert result.data["suppressed"] == 1


def test_only_the_named_rule_is_ignored(check: Checker) -> None:
    assert check(_TYPO.format("  # flow: ignore FLOW003")).codes == ["FLOW001"]
    assert check(_TYPO.format("  # flow: ignore FLOW003, FLOW001")).codes == []


@pytest.mark.parametrize("comment", ["# flow: ignore", "# flow: ignore all", "# flow: exernal"])
def test_a_comment_without_a_rule_does_nothing_and_says_so(check: Checker, comment: str) -> None:
    result = check(_TYPO.format(f"  {comment}"))
    assert result.codes == ["FLOW001", "FLOW000"]
    assert result.data["suppressed"] == 0


def test_comments_in_strings_are_text(check: Checker) -> None:
    assert check(_TYPO.format('; print("# flow: ignore FLOW001")')).codes == ["FLOW001"]


# The command


def test_the_text_shows_the_workflow_and_how_to_fix_it(check: Checker) -> None:
    path = check.write(
        "app.py",
        IMPORTS
        + textwrap.dedent(
            """
            orders = flows.workflow(type="order", initial_state="charge")

            @orders.state("charge")
            def charge(ctx):
                transition("ship")

            @orders.state("ship")
            def ship(ctx):
                return transition("waiting")

            @orders.state("late")
            def late(ctx):
                return complete()

            orders.signal("order-1", signal="paid", if_state="waiting", transition_to="late")
            """
        ),
    )
    exit_code, out, _err = check.run()
    assert exit_code == 1
    assert out == (
        f"order ({path}:4)\n"
        "  charge -> completed\n"
        "  ship -> waiting  (never reached)\n"
        "  waiting -> late  (no handler: a signal moves it on)\n"
        "  late -> completed  (never reached)\n"
        "\n"
        f'{path}:8: error FLOW006: "charge" builds transition("ship") but does not return it\n'
        "  why: only what a handler returns counts, and one that returns nothing completes "
        "the Flow\n"
        '  fix: return transition("ship")\n'
        "\n"
        "1 workflow, 1 error, 0 warnings, 0 recommendations, 0 suppressed, 0 not checked\n"
    )


def test_the_places_that_cannot_be_read_are_named(check: Checker) -> None:
    result = check(
        """
        from somewhere import Base, choose, judged, states

        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition(choose(ctx.payload))

        @orders.state(states.PACK)
        def pack(ctx):
            return complete()

        @orders.state("ship")
        def ship(ctx):
            return judged(ctx)

        orders.state("bill")(states.bill)

        def add(more):
            @more.state("note")
            def note(ctx):
                return complete()

        from ferricstore import state

        class Trip(Base):
            @state("book")
            def book(self, ctx):
                return complete()
        """
    )
    app = check.root / "app.py"
    lines = app.read_text(encoding="utf-8").splitlines()
    unread = result.data["unread"]
    assert {place["file"] for place in unread} == {str(app)}
    assert [(lines[place["line"] - 1].strip(), place["what"]) for place in unread] == [
        ("return transition(choose(ctx.payload))", "the name of the next state"),
        ("@orders.state(states.PACK)", "the name of the state"),
        ("return judged(ctx)", "what this returns"),
        ('orders.state("bill")(states.bill)', "the handler"),
        ('@more.state("note")', "which workflow this is"),
        ("class Trip(Base):", "the class it inherits from"),
    ]
    assert result.data["not_checked"] == 6


def test_the_text_names_the_places_that_cannot_be_read(check: Checker) -> None:
    path = check.write(
        "app.py",
        IMPORTS
        + textwrap.dedent(
            """
            from somewhere import states

            orders = flows.workflow(type="order", initial_state="charge")

            @orders.state("charge")
            def charge(ctx):
                return complete()

            @orders.state(states.PACK)
            def pack(ctx):
                return complete()
            """
        ),
    )
    exit_code, out, _err = check.run()
    assert exit_code == 0
    assert out == (
        f"order ({path}:6)\n"
        "  charge -> completed\n"
        "  ... and states, or handlers, that cannot be read\n"
        "\n"
        "not checked, because it cannot be read before the program runs:\n"
        f"  {path}:12: the name of the state\n"
        "\n"
        "1 workflow, 0 errors, 0 warnings, 0 recommendations, 0 suppressed, 1 not checked\n"
    )


def test_a_workflow_is_found_when_no_name_of_a_state_can_be_read(check: Checker) -> None:
    result = check(
        """
        from ferricstore import Workflow, state
        from somewhere import CHARGE

        class Order(Workflow):
            type = "order"
            initial_state = CHARGE

            @state(CHARGE)
            def charge(self, ctx):
                return complete()
        """
    )
    assert result.found == []
    assert result.data["workflows"] == 1
    [place] = result.data["unread"]
    assert (place["line"], place["what"]) == (11, "the name of the state")


def test_json_has_what_a_program_needs(check: Checker) -> None:
    result = check(_TYPO.format(""))
    assert set(result.data) == {
        "workflows",
        "errors",
        "suppressed",
        "not_checked",
        "unread",
        "diagnostics",
        "graph",
    }
    assert result.data["errors"] == 1
    [diagnostic] = result.data["diagnostics"]
    assert set(diagnostic) == {
        "code",
        "severity",
        "file",
        "line",
        "workflow",
        "state",
        "message",
        "why",
        "fix",
    }
    assert diagnostic["file"] == str(check.root / "app.py")


def test_a_long_choice_is_read_in_no_time(check: Checker) -> None:
    parts = " or ".join(f"(None if ctx.payload == {i} else ctx.id)" for i in range(60))
    script = check.write(
        "app.py",
        IMPORTS
        + textwrap.dedent(
            f"""
            orders = flows.workflow(type="order", initial_state="charge")

            @orders.state("charge")
            def charge(ctx):
                return {parts} or complete()
            """
        ),
    )
    done = subprocess.run(
        [sys.executable, "-m", "ferricstore.check", str(script)],
        capture_output=True,
        timeout=20,
        check=False,
    )
    assert done.returncode == 0


def test_no_workflow_is_said_clearly(check: Checker) -> None:
    check.write("app.py", "print('hello')\n")
    exit_code, out, _err = check.run()
    assert exit_code == 0
    assert "no workflow found" in out
    assert "nothing was checked" in out


def test_a_path_that_is_not_there(check: Checker, capsys: pytest.CaptureFixture[str]) -> None:
    assert main([str(check.root / "missing.py")]) == 2
    assert "missing.py" in capsys.readouterr().err


@pytest.mark.parametrize(
    "content", [b"def broken(:\n", b"x = '\xff'\n", b"x = 1\x00\n", b"# coding: nonsense\n"]
)
def test_files_that_are_not_python(check: Checker, content: bytes) -> None:
    (check.root / "broken.py").write_bytes(content)
    (check.root / "worse.py").write_bytes(content)
    exit_code, out, err = check.run()
    assert exit_code == 2
    assert out == ""
    assert "broken.py" in err
    assert "worse.py" in err


def test_wrong_options_are_bad_input(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        main([])
    assert stopped.value.code == 2
    assert "PATH" in capsys.readouterr().err


def test_installed_packages_are_not_your_code(check: Checker) -> None:
    check.write("env/pyvenv.cfg", "")
    check.write("env/lib/site.py", IMPORTS + _TYPO.format(""))
    check.write(".hidden/app.py", IMPORTS + _TYPO.format(""))
    check.write("node_modules/x/app.py", IMPORTS + _TYPO.format(""))
    assert check.files().data["workflows"] == 0


def test_a_path_given_twice_is_checked_once(
    check: Checker, capsys: pytest.CaptureFixture[str]
) -> None:
    path = check.write("app.py", IMPORTS + _TYPO.format(""))
    assert main(["--json", str(path), str(check.root)]) == 1
    assert json.loads(capsys.readouterr().out)["workflows"] == 1


def test_names_that_lead_in_circles_come_to_an_end(check: Checker) -> None:
    modules = [f"m{number}" for number in range(12)]
    stars = "".join(f"from {module} import *\n" for module in modules)
    for module in modules:
        check.write(f"{module}.py", stars)
    turns = "    a = b if a else c\n    b = c if b else a\n    c = a if c else b\n" * 20
    signal = '    undefined().signal("order-1", signal="s", if_state=a, transition_to=b)\n'
    check.write("turns.py", f"from app import orders\n{stars}def turn(a, b, c):\n{turns}{signal}")
    result = check(
        """
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            return transition(next_state(ctx))

        def next_state(ctx):
            return next_state(ctx) or unknown(ctx)
        """
    )
    assert result.found == [("FLOW005", "warning", "charge")]


def test_the_code_is_never_run(check: Checker) -> None:
    ran = check.root / "ran"
    check.write(
        "app.py",
        f"""
        import a_module_that_is_not_there
        from pathlib import Path
        from ferricstore import WorkflowClient, transition

        Path({str(ran)!r}).touch()
        orders = WorkflowClient.from_url("ferric://nowhere:1").workflow(type="o", initial_state="a")

        @orders.state("a")
        def a(ctx):
            return transition("b")
        """,
    )
    done = subprocess.run(
        [sys.executable, "-m", "ferricstore.check", str(check.root)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 1, done.stderr
    assert "FLOW001" in done.stdout
    assert done.stderr == ""
    assert not ran.exists()


def test_the_command_loads_only_the_standard_library() -> None:
    program = (
        "import sys, ferricstore.check.cli\n"
        "names = {name.partition('.')[0] for name in sys.modules}\n"
        "print(sorted(names - sys.stdlib_module_names - {'__main__', 'ferricstore'}))\n"
        "print(sorted(n for n in sys.modules if n.startswith('ferricstore.')\n"
        "             and not n.startswith('ferricstore.check')))\n"
    )
    done = subprocess.run(
        [sys.executable, "-S", "-c", program],
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
        env={"PYTHONPATH": str(ROOT / "src")},
    )
    assert done.stdout == "[]\n[]\n"


# Our own code


def test_the_examples_have_no_errors(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--json", str(ROOT / "examples")]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["workflows"] >= 5
    assert data["diagnostics"] == []


def test_the_guide_shows_what_the_command_prints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    program = guide_examples()[OWN_GUIDE][0]
    (tmp_path / "orders.py").write_text(program.code, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    assert main(["orders.py"]) == 1
    printed = capsys.readouterr().out
    assert f"```text\n{printed}```" in OWN_GUIDE.read_text(encoding="utf-8")


def test_the_recipe_of_the_guide_does_what_the_rule_says(check: Checker) -> None:
    [recipe] = [
        each.code for each in guide_examples()[OWN_GUIDE] if "INSERT INTO done" in each.code
    ]
    check.write("app.py", recipe)
    assert check.files().codes == []
    check.write("app.py", recipe.replace("if saved.rowcount == 1:", "if True:"))
    assert check.files().codes == ["FLOW103"]


def test_the_guide_describes_every_rule() -> None:
    source = (ROOT / "src/ferricstore/check/rules.py").read_text(encoding="utf-8")
    rows = re.findall(r"^\| (FLOW\d+) \|", OWN_GUIDE.read_text(encoding="utf-8"), re.MULTILINE)
    assert sorted(rows) == sorted(set(re.findall(r'"(FLOW\d+)"', source)))


@pytest.mark.parametrize(
    "guide", [guide for guide in GUIDES if guide != OWN_GUIDE], ids=lambda guide: guide.stem
)
def test_the_guides_have_no_errors(check: Checker, guide: Path) -> None:
    lines = [""] * (len(guide.read_text(encoding="utf-8").splitlines()) + 1)
    for example in guide_examples()[guide]:
        for offset, line in enumerate(example.code.splitlines()):
            lines[example.line - 1 + offset] = line
    check.write("guide.py", "\n".join(lines))
    result = check.files()
    errors = [d for d in result.data["diagnostics"] if d["severity"] == "error"]
    assert errors == []


@pytest.mark.parametrize("terms", [400, 2000])
def test_code_that_is_nested_too_deeply(check: Checker, terms: int) -> None:
    """Exit code 1 would say that the workflow has an error."""
    text = " + ".join(["ctx.id"] * terms)
    before = 'deep = flows.workflow(type="deep", initial_state="start")\n@deep.state("start")\n'
    code = f"{before}def start(ctx):\n    print({text})\n    return complete()\n"
    check.write("app.py", IMPORTS + code)
    exit_code, out, err = check.run()
    assert (exit_code, out) == (2, "")
    assert "nested too deeply" in err

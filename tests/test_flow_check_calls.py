"""What a handler returns when that comes from a call: followed, or said to be unknown.

Nothing is guessed. A handler that seems to complete, and does not, makes the overview wrong and
tells that later states are never reached.
"""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from tests.flow_checker import Checked, Checker

HANDLER = """
orders = flows.workflow(type="order", initial_state="charge")

@orders.state("charge")
def charge(ctx):
{body}

@orders.state("ship")
def ship(ctx):
    return complete()
"""


@pytest.fixture
def check(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Checker:
    return Checker(tmp_path, capsys)


def returned(check: Checker, before: str, body: str) -> Checked:
    return check(
        textwrap.dedent(before)
        + HANDLER.format(body=textwrap.indent(textwrap.dedent(body), "    "))
    )


RULES = """
def paid(order):
    return transition("ship")

def declined(order, why="no"):
    return fail(error=why)

RULES = {"paid": paid, "declined": declined}
"""


@pytest.mark.parametrize(
    ("before", "body", "ways"),
    [
        pytest.param(
            RULES,
            'return RULES[ctx.payload["kind"]](ctx.payload)',
            ["ship", "failed"],
            id="a table",
        ),
        pytest.param(RULES, 'return RULES["paid"](ctx.payload)', ["ship"], id="one of a table"),
        pytest.param(
            RULES,
            'return RULES.get(ctx.payload["kind"], paid)(ctx.payload)',
            ["ship", "failed"],
            id="a table with a default",
        ),
        pytest.param(
            RULES,
            'rule = RULES[ctx.payload["kind"]]\nreturn rule(ctx.payload)',
            ["ship", "failed"],
            id="a name for one of a table",
        ),
        pytest.param(
            'NEXT = {"paid": transition("ship"), "declined": fail(error="no")}',
            'return NEXT[ctx.payload["kind"]]',
            ["ship", "failed"],
            id="a table of outcomes",
        ),
        pytest.param(
            'SHIP = transition("ship")\nNEXT = {"paid": SHIP, "declined": fail(error="no")}',
            'return NEXT[ctx.payload["kind"]]',
            ["ship", "failed"],
            id="a table of names for outcomes",
        ),
        pytest.param(
            'SHIP = transition("ship")\nNEXT = {"declined": fail(error="no")}',
            'return NEXT.get(ctx.payload["kind"], SHIP)',
            ["ship", "failed"],
            id="a table of outcomes with a default",
        ),
        pytest.param(
            RULES + 'from functools import partial\nrefuse = partial(declined, why="stolen")\n',
            "return refuse(ctx.payload)",
            ["failed"],
            id="partial",
        ),
        pytest.param(
            'import functools\non = functools.partial(transition, "ship")',
            "return on()",
            ["ship"],
            id="partial of an outcome",
        ),
        pytest.param(
            """
            class Router:
                def next(self, order):
                    return transition("ship")

            router = Router()
            """,
            "return router.next(ctx.payload)",
            ["ship"],
            id="an object of your own",
        ),
        pytest.param(
            RULES,
            "rule = paid\nif ctx.payload:\n    rule = declined\nreturn rule(ctx.payload)",
            ["ship", "failed"],
            id="a name that gets another one",
        ),
        pytest.param(
            RULES,
            "return (paid if ctx.payload else declined)(ctx.payload)",
            ["ship", "failed"],
            id="one or the other",
        ),
        pytest.param(
            RULES,
            """
            for rule in (paid, declined):
                if ctx.payload:
                    return rule(ctx.payload)
            return retry()
            """,
            ["ship", "failed", "retry"],
            id="one of a list",
        ),
        pytest.param(
            'NEXT = {"declined": fail(error="no")}',
            'return NEXT.get(ctx.payload["kind"]) or transition("ship")',
            ["ship", "failed"],
            id="a table that may not have it",
        ),
        pytest.param(
            """
            class Rules:
                def __init__(self, next_):
                    self.next = next_

                def get(self):
                    return self.next

            rules = Rules(transition("ship"))
            """,
            "return rules.get()",
            ["ship"],
            id="what a constructor gets",
        ),
        pytest.param(
            RULES,
            "next_, order = paid(ctx.payload), ctx.payload\nreturn next_",
            ["ship"],
            id="one of two",
        ),
        pytest.param(
            "import asyncio" + RULES,
            "next_, order = await asyncio.gather(paid(1), ctx.client.get(ctx.id))\nreturn next_",
            ["ship"],
            id="several at once",
        ),
        pytest.param(
            """
            class Next:
                SHIP = transition("ship")
            """,
            "return Next.SHIP",
            ["ship"],
            id="an outcome of a class",
        ),
    ],
)
def test_a_call_is_followed(check: Checker, before: str, body: str, ways: list[str]) -> None:
    result = returned(check, before, body)
    assert result.goes_to()["charge"] == ways
    assert result.data["not_checked"] == 0
    assert result.codes == ([] if "ship" in ways else ["FLOW004"])


@pytest.mark.parametrize(
    ("before", "body"),
    [
        pytest.param(
            "from rules import decide", "return decide(ctx.payload)", id="another package"
        ),
        pytest.param(
            "import rules", "return rules.decide(ctx.payload)", id="a module of another package"
        ),
        pytest.param("from rules import NEXT", "return NEXT", id="an outcome of another package"),
        pytest.param(
            "from rules import NEXT", 'return NEXT[ctx.payload["kind"]]', id="a table of another"
        ),
        pytest.param(
            "from rules import RULES",
            'return RULES[ctx.payload["kind"]](ctx.payload)',
            id="a table of functions of another",
        ),
        pytest.param(
            "from rules import Router\nrouter = Router()",
            "return router.next(ctx.payload)",
            id="an object of another package",
        ),
        pytest.param(
            'from rules import decide\nNEXT = {"paid": decide("paid")}',
            'return NEXT[ctx.payload["kind"]]',
            id="made before by another package",
        ),
        pytest.param(
            "from rules import decide",
            "answer = decide(ctx.payload)\nreturn answer",
            id="by way of a variable",
        ),
        pytest.param(
            "from rules import decide",
            "return decide(ctx.payload) or complete()",
            id="or something else",
        ),
        pytest.param(
            "from rules import decide\ndef ask(order):\n    return decide(order)\n",
            "return ask(ctx.payload)",
            id="by way of your own function",
        ),
    ],
)
def test_a_call_that_cannot_be_followed_is_not_guessed_at(
    check: Checker, before: str, body: str
) -> None:
    result = returned(check, before, body)
    assert result.codes == []
    assert [place["what"] for place in result.data["unread"]] == ["what this returns"]
    [charge] = [s for s in result.data["graph"][0]["states"] if s["state"] == "charge"]
    assert (charge["next"], charge["reads"]) == ([], False)
    assert "?  (not all of it can be read)" in check.run()[1].splitlines()[1]


def test_an_unknown_call_in_a_loop_is_followed_to_the_end(check: Checker) -> None:
    result = returned(
        check,
        "import asyncio\nfrom rules import decide",
        """
        answer = None
        while answer is None:
            answer = asyncio.to_thread(decide, ctx) or asyncio.to_thread(decide, ctx.payload)
        return answer
        """,
    )
    assert result.codes == []
    assert result.data["not_checked"] == 2


def test_an_object_that_a_class_gets_is_not_guessed_at(check: Checker) -> None:
    result = check(
        """
        from ferricstore import Workflow, state

        class Orders(Workflow):
            type = "order"
            initial_state = "charge"

            def __init__(self, client, router):
                super().__init__(client)
                self.router = router

            @state("charge")
            def charge(self, ctx):
                return self.router.next(ctx.payload)

            @state("ship")
            def ship(self, ctx):
                return complete()
        """
    )
    assert result.codes == []
    assert result.data["not_checked"] == 1


@pytest.mark.parametrize(
    ("before", "body"),
    [
        pytest.param("import json", "return json.loads(ctx.payload)", id="Python itself"),
        pytest.param(
            "import json",
            'order = json.loads(ctx.payload)\nreturn order.get("total")',
            id="data that Python itself read",
        ),
        pytest.param("", 'return ctx.payload.get("total")', id="the payload"),
        pytest.param(
            "", 'order = ctx.payload\nreturn order["lines"].pop()', id="a name for the payload"
        ),
        pytest.param(
            'def total(order):\n    return order.get("total")\n',
            "return total(ctx.payload)",
            id="the payload in your own function",
        ),
        pytest.param("", 'return " ".join(ctx.payload)', id="a text"),
        pytest.param(
            "import sqlite3\nshop = sqlite3.connect('shop.db')",
            'return shop.execute("SELECT 1").fetchone()',
            id="a database of Python itself",
        ),
        pytest.param(
            "import requests", "return requests.get(ctx.payload).json()", id="a known package"
        ),
        pytest.param(
            "class Receipt:\n    pass\n", "return Receipt()", id="an object of your own class"
        ),
        pytest.param("", 'return ctx.client.get("other")', id="the client"),
        pytest.param(
            'from rules import price\nPRICES = {"cup": price("cup")}',
            "return PRICES",
            id="a table with something of another package",
        ),
        pytest.param(
            'PRICES = {"cup": 5}', 'return PRICES.get(ctx.payload["item"], 0)', id="a table of data"
        ),
        pytest.param("", "return flows.flow.get(ctx.id)", id="a client of your own"),
        pytest.param(
            "from rules import decide",
            'return {"answer": decide(ctx.payload)}',
            id="a table with an answer in it",
        ),
        pytest.param(
            "from rules import decide",
            'return f"{decide(ctx.payload)}"',
            id="a text with an answer in it",
        ),
        pytest.param(
            "from rules import decide",
            "decide(ctx.payload)\nreturn None",
            id="an answer that is not used",
        ),
        pytest.param(
            "from rules import decide",
            "if decide(ctx.payload):\n    return None\nreturn 1",
            id="an answer that is only looked at",
        ),
    ],
)
def test_a_plain_value_completes_the_flow(check: Checker, before: str, body: str) -> None:
    result = returned(check, before, body)
    assert result.goes_to()["charge"] == ["completed"]
    assert result.data["not_checked"] == 0
    assert result.codes == ["FLOW004"]


def test_a_return_in_finally_counts(check: Checker) -> None:
    result = returned(
        check,
        "",
        """
        try:
            return transition("nowhere")
        finally:
            return transition("ship")
        """,
    )
    assert result.codes == []
    assert result.goes_to()["charge"] == ["ship"]


def test_parts_of_an_answer_are_not_guessed_at(check: Checker) -> None:
    before = "from rules import decide"
    for body in (
        "next_, why = decide(ctx.payload)\nreturn next_",
        "for next_ in decide(ctx.payload):\n    return next_\nreturn fail()",
        "with decide(ctx.payload) as next_:\n    return next_",
        "return decide(ctx.payload).next",
        "import rules\nreturn rules.NEXT",
    ):
        result = returned(check, before, body)
        assert result.data["not_checked"] == 1, body
        assert result.codes == [], body


def test_functions_that_all_call_each_other_are_read_to_the_end(check: Checker) -> None:
    count = 40
    helpers = ["import requests\n"]
    for one in range(count):
        ways = [
            f"    if ctx.payload == {other}:\n"
            f"        return step{(one + other) % count}(ctx, headers, client)\n"
            for other in range(1, count)
        ]
        helpers.append(
            f"def step{one}(ctx, headers, client):\n"
            "    requests.post('https://example.com', headers=headers)\n"
            "    client.create(ctx.id, type='order', state='ship')\n"
            f"{''.join(ways)}    return complete()\n"
        )
    body = 'return step0(ctx, {"Idempotency-Key": ctx.id}, client)'
    result = returned(check, "".join(helpers), body)
    assert result.codes == []
    assert [place["what"] for place in result.data["unread"]] == ["what this returns"]

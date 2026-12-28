"""What the checker says about work that a second run of a handler would do twice.

These rules only recommend. Advice that is wrong for the place does harm all the same: a key
that is the same for two payments makes the second one disappear.
"""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from ferricstore.check.cli import main
from tests.flow_checker import IMPORTS, Checked, Checker

_ORDERS = 'orders = flows.workflow(type="order", initial_state="charge")\n'


@pytest.fixture
def check(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Checker:
    return Checker(tmp_path, capsys)


def charge(
    check: Checker, body: str, before: str = "", ending: str = "return complete()"
) -> Checked:
    """Check a workflow with one state, whose handler does this."""
    lines = textwrap.dedent(body).strip("\n") + f"\n{ending}\n"
    handler = f'\n@orders.state("charge")\ndef charge(ctx):\n{textwrap.indent(lines, "    ")}'
    return check(textwrap.dedent(before) + _ORDERS + handler)


# FLOW101: a call that is not safe to repeat


@pytest.mark.parametrize(
    ("before", "body"),
    [
        ("import requests", 'requests.post("https://bank", json={"total": ctx.payload["total"]})'),
        ("import requests", 'requests.patch("https://bank")'),
        ("import requests", 'requests.request("post", "https://bank")'),
        ("import requests", 'requests.request(method="POST", url="https://bank")'),
        ("import requests as http", 'answer = http.post("https://bank")'),
        ("from requests import post as send", 'send("https://bank")'),
        ("import requests\nbank = requests.Session()", 'bank.post("https://bank")'),
        ("import requests", 'requests.post("https://bank", headers={"Authorization": "me"})'),
        ("import requests\nWHO = {'User-Agent': 'me'}", 'requests.post("https://b", headers=WHO)'),
        (
            "import requests\ndef who():\n    return {'User-Agent': 'me'}",
            'requests.post("https://bank", headers=who())',
        ),
        ("import requests", 'requests.post("https://bank", headers=None)'),
        ("import requests", 'requests.post("https://bank", headers=dict(Accept="json"))'),
        ("import requests\nME = {'A': 'b'}", 'requests.post("https://b", headers=dict(ME, C="d"))'),
        ("import requests\nwho = lambda: {'A': 'b'}", 'requests.post("https://b", headers=who())'),
        ("import httpx", 'with httpx.Client() as bank:\n    bank.post("https://bank")'),
        ("import httpx\nbank = httpx.Client()", 'if ctx.payload:\n    bank.post("https://bank")'),
        ("import httpx", 'with httpx.stream("POST", "https://bank") as answer:\n    pass'),
        ("from urllib.request import urlopen", 'urlopen("https://bank", data=b"1")'),
        (
            "from urllib.request import Request, urlopen",
            'asked = Request("https://bank", data=b"1")\nurlopen(asked)',
        ),
        (
            "import urllib.request",
            'urllib.request.urlopen(urllib.request.Request("https://bank", method="POST"))',
        ),
        ("import stripe", "stripe.PaymentIntent.create(amount=100)"),
        ("from stripe import Refund", "Refund.create(charge=ctx.payload)"),
        ("import stripe", "stripe.checkout.Session.create()"),
        (
            "import stripe\nbank = stripe.StripeClient('key')",
            'bank.v1.payment_intents.create(params={"amount": 1})',
        ),
        (
            "import stripe\ndef bank():\n    return stripe.StripeClient('key')",
            'bank().payment_intents.create({"amount": 1}, {"stripe_account": "me"})',
        ),
        (
            "import smtplib",
            'with smtplib.SMTP("mail") as mail:\n    mail.send_message(ctx.payload)',
        ),
        ("import smtplib", 'mail = smtplib.SMTP_SSL("mail")\nmail.sendmail("me", "you", "hi")'),
        ("import boto3\nses = boto3.client('ses')", 'ses.send_email(Source="me")'),
        ("import boto3", 'boto3.client("sesv2").send_email()'),
        ("from sendgrid import SendGridAPIClient", 'SendGridAPIClient("key").send(ctx.payload)'),
        ("import resend", 'resend.Emails.send({"to": "you"})'),
        ("from twilio.rest import Client", 'Client("a", "b").messages.create(to="you", body="hi")'),
        ("from slack_sdk import WebClient", 'WebClient("key").chat_postMessage(channel="c")'),
    ],
)
def test_a_known_call_without_a_key(check: Checker, before: str, body: str) -> None:
    result = charge(check, body, before + "\n")
    assert result.found == [("FLOW101", "recommendation", "charge")]
    assert result.exit_code == 0
    [diagnostic] = result.data["diagnostics"]
    assert "ctx.id}:charge" in diagnostic["fix"]
    assert "runs again" in diagnostic["why"]


_KEY = 'f"{ctx.id}:charge"'


@pytest.mark.parametrize(
    ("before", "body"),
    [
        # The key is there.
        ("import requests", f'requests.post("https://b", headers={{"Idempotency-Key": {_KEY}}})'),
        ("import requests", f'requests.post("https://b", headers={{"idempotency-key": {_KEY}}})'),
        ("import requests", f'requests.post("https://b", headers={{"PayPal-Request-Id": {_KEY}}})'),
        ("import requests", f'requests.post("https://b", json={{"idempotency_key": {_KEY}}})'),
        (
            "import requests\nHEADER = 'Idempotency-Key'",
            f'requests.post("https://b", headers={{HEADER: {_KEY}}})',
        ),
        (
            "import requests",
            f'headers = {{"A": "b"}}\nheaders["Idempotency-Key"] = {_KEY}\n'
            'requests.post("https://b", headers=headers)',
        ),
        (
            "import requests",
            f'headers = {{}}\nheaders.update({{"Idempotency-Key": {_KEY}}})\n'
            'requests.post("https://b", headers=headers)',
        ),
        (
            "import requests\nWHO = {'User-Agent': 'me'}",
            f'requests.post("https://b", headers={{**WHO, "Idempotency-Key": {_KEY}}})',
        ),
        (
            "import requests\nWHO = {'User-Agent': 'me'}",
            f'requests.post("https://b", headers=WHO | {{"Idempotency-Key": {_KEY}}})',
        ),
        (
            "import requests",
            f'requests.post("https://b", headers=dict([], **{{"Idempotency-Key": {_KEY}}}))',
        ),
        (
            "import requests\ndef key(ctx):\n    return {'Idempotency-Key': ctx.id}",
            'requests.post("https://b", headers=key(ctx))',
        ),
        (
            "from urllib.request import Request, urlopen",
            f'urlopen(Request("https://b", b"1", {{"Idempotency-Key": {_KEY}}}))',
        ),
        (
            "from urllib.request import Request, urlopen",
            f'asked = Request("https://b", b"1")\nasked.add_header("Idempotency-Key", {_KEY})\n'
            "urlopen(asked)",
        ),
        ("import stripe", f"stripe.PaymentIntent.create(amount=1, idempotency_key={_KEY})"),
        (
            "import stripe\nbank = stripe.StripeClient('key')",
            f'bank.v1.refunds.create(params={{}}, options={{"idempotency_key": {_KEY}}})',
        ),
        ("import resend", f'resend.Emails.send({{}}, {{"idempotency_key": {_KEY}}})'),
        # Nobody can tell whether it is there.
        ("import requests", 'requests.post("https://b", headers=ctx.payload["headers"])'),
        ("import requests\nimport me", 'requests.post("https://b", headers=me.headers())'),
        ("import requests\nimport me", 'requests.post("https://b", headers={me.KEY: ctx.id})'),
        ("import requests\nimport me", 'requests.post("https://b", headers={**me.HEADERS})'),
        ("import requests", 'requests.post("https://b", **ctx.payload)'),
        ("import requests", 'requests.post("https://b", headers={"X-Request-Id": ctx.id})'),
        ("import stripe", "stripe.PaymentIntent.create(**ctx.payload)"),
        # A second time changes nothing.
        ("import requests", 'requests.get("https://b")'),
        ("import requests", 'requests.put("https://b/7", json={})'),
        ("import requests", 'requests.delete("https://b/7")'),
        ("import requests", 'requests.request("GET", "https://b")'),
        ("from urllib.request import urlopen", 'urlopen("https://b")'),
        (
            "from urllib.request import Request, urlopen",
            'urlopen(Request("https://b", b"1", method="PUT"))',
        ),
        ("import stripe", 'stripe.PaymentIntent.retrieve("pi_1")'),
        ("import boto3", 'boto3.client("s3").send_email()'),
        # Something else, or not known.
        ("import requests", 'requests.request(ctx.payload["method"], "https://b")'),
        ("import blog", 'blog.post("hello")'),
        ("import blog\nrequests = blog.Session()", 'requests.post("hello")'),
        ("def post(url):\n    print(url)", 'post("https://b")'),
        ("", 'ctx.payload["session"].post("https://b")'),
        ("", 'bank_that_is_nowhere.post("https://b")'),
    ],
)
def test_a_call_that_is_left_alone(check: Checker, before: str, body: str) -> None:
    assert charge(check, body, before + "\n").codes == []


def test_code_that_no_handler_calls_is_left_alone(check: Checker) -> None:
    before = 'import requests\ndef main():\n    requests.post("https://shop")\n'
    assert charge(check, "pass", before).codes == []


def test_functions_of_your_own_are_followed(check: Checker) -> None:
    check.write(
        "bank.py",
        """
        import requests

        class Bank:
            def __init__(self):
                self.http = requests.Session()

            def pay(self, total):
                return self.http.post("https://bank", json={"total": total})
        """,
    )
    result = charge(check, "bank.pay(ctx.payload)", "from bank import Bank\nbank = Bank()\n")
    diagnostic = result.only("FLOW101")
    assert diagnostic["file"].endswith("bank.py")
    assert diagnostic["line"] == 9
    assert (diagnostic["workflow"], diagnostic["state"]) == ("order", "charge")
    # The function has no ctx: the handler has to make the key.
    assert "hand" in diagnostic["fix"]


def test_a_type_tells_what_a_parameter_is(check: Checker) -> None:
    before = """
        import httpx

        def pay(bank: httpx.Client, other):
            other.post("https://bank")
            bank.post("https://bank")
    """
    result = charge(check, "pay(make_client(), make_client())", before)
    assert result.only("FLOW101")["line"] == 8


def test_a_function_of_your_own_that_takes_a_key_and_gets_none(check: Checker) -> None:
    before = """
        import stripe

        def pay(total, idempotency_key=None):
            stripe.Charge.create(amount=total, idempotency_key=idempotency_key)
    """
    diagnostic = charge(check, "pay(100)", before).only("FLOW101")
    assert "pay" in diagnostic["message"]
    assert 'idempotency_key=f"{ctx.id}:charge"' in diagnostic["fix"]
    assert diagnostic["line"] == 12
    for given in (f"pay(100, {_KEY})", f"pay(100, idempotency_key={_KEY})", "pay(*ctx.payload)"):
        assert charge(check, given, before).codes == []


@pytest.mark.parametrize(
    ("does", "call", "found"),
    [
        # It only counts when it makes a call of the list, itself or through another function.
        ('requests.post("https://bank", headers=named)', "ask()", True),
        ("send(idempotency_key=idempotency_key)", "ask()", True),
        ('requests.get("https://bank", headers=named)', "ask()", False),
        ('requests.put("https://bank", headers=named)', "ask()", False),
        ("return named", "ask()", False),
        ("bank.unknown(idempotency_key)", "ask()", False),
        ("ask(idempotency_key)", "ask()", False),
        # Whether this is a POST depends on what the caller asks for.
        ('requests.request(method, "https://bank", headers=named)', "ask()", False),
        ('return named if method == "GET" else requests.post("https://bank")', "ask()", True),
        ('return named if method == "GET" else requests.post("https://bank")', 'ask("GET")', False),
    ],
)
def test_a_function_of_your_own_counts_for_what_it_does(
    check: Checker, does: str, call: str, found: bool
) -> None:
    before = f"""
        import requests

        def send(idempotency_key):
            requests.post("https://bank", headers={{"Idempotency-Key": idempotency_key}})

        def ask(method="POST", idempotency_key=None):
            named = {{"Idempotency-Key": idempotency_key}}
            {does}
    """
    result = charge(check, call, before)
    assert [d["code"] for d in result.data["diagnostics"] if "ask(" in d["message"]] == (
        ["FLOW101"] if found else []
    )


@pytest.mark.parametrize(
    "run",
    [
        'lambda: requests.post("https://bank")',
        "pay",
        "lambda: pay()",
        "partial(pay)",
        'partial(requests.post, "https://bank")',
    ],
)
def test_what_a_step_runs_can_run_twice(check: Checker, run: str) -> None:
    before = """
        import requests
        from functools import partial

        def pay():
            requests.post("https://bank")
    """
    result = check(
        f"""
        {textwrap.indent(textwrap.dedent(before), " " * 8).strip()}

        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            ctx.step(name="pay", run={run}, to_state="ship")
            return ship(ctx)

        @orders.state("ship")
        def ship(ctx):
            requests.post("https://post")
            return complete()
        """
    )
    # After the step the Flow is in the next state, and that one runs again.
    assert result.found == [
        ("FLOW101", "recommendation", "charge"),
        ("FLOW101", "recommendation", "ship"),
    ] or result.found == [
        ("FLOW101", "recommendation", "ship"),
        ("FLOW101", "recommendation", "charge"),
    ]
    assert result.goes_to() == {"charge": ["ship"], "ship": ["completed"]}


def test_what_a_step_runs_says_nothing_about_the_answer(check: Checker) -> None:
    """The function that a step runs gives a value, and not where the Flow goes."""
    result = check(
        """
        import somewhere
        orders = flows.workflow(type="order", initial_state="charge")

        @orders.state("charge")
        def charge(ctx):
            ctx.step(name="pay", run=lambda: somewhere.pay(ctx), to_state="ship")
            return ship(ctx)

        @orders.state("ship")
        def ship(ctx):
            return complete()
        """
    )
    assert result.codes == []
    assert result.data["not_checked"] == 0


def test_async_handlers(check: Checker) -> None:
    result = check(
        """
        import asyncio
        import aiohttp
        import httpx
        import requests
        from ferricstore import AsyncWorkflowClient

        orders = AsyncWorkflowClient.from_url("ferric://x").workflow(type="o", states=["a", "b"])

        async def decide(ctx):
            async with aiohttp.ClientSession() as http, http.post("https://one") as answer:
                return await answer.json()

        def later(ctx):
            requests.post("https://two")
            return transition("b")

        @orders.state("a")
        async def a(ctx):
            await decide(ctx)
            await asyncio.to_thread(requests.post, "https://three")
            await asyncio.get_running_loop().run_in_executor(None, requests.post, "https://four")
            return await asyncio.to_thread(later, ctx)

        @orders.state("b")
        async def b(ctx):
            async with httpx.AsyncClient() as http:
                await asyncio.gather(http.post("https://five"), http.get("https://six"))
            return complete()
        """
    )
    lines = {(d["state"], d["line"]) for d in result.data["diagnostics"]}
    assert lines == {("a", 13), ("a", 17), ("a", 23), ("a", 24), ("b", 30)}
    assert set(result.codes) == {"FLOW101"}
    # What runs in a thread also tells where the Flow goes.
    assert result.goes_to() == {"a": ["b"], "b": ["completed"]}


_EFFECT = 'ctx.effect("pay", "payment", idempotency_key=f"{ctx.id}:pay", replay=again)'


@pytest.mark.parametrize(
    "body",
    [
        f'{_EFFECT}.call(requests.post, "https://bank")',
        f'effect = {_EFFECT}\neffect.call(lambda: requests.post("https://bank"))',
        f'@{_EFFECT}\ndef pay():\n    return requests.post("https://bank")\npay()',
        f'with {_EFFECT} as effect:\n    if effect.reservation.decision == "reserved":\n'
        '        requests.post("https://bank")',
        'ctx.flow.effect_reserve("pay")\nrequests.post("https://bank")',
        'ctx.effect("p", "p", idempotency_key="k", replay=lambda note: requests.post("https://b"))',
    ],
)
def test_calls_through_an_effect_are_left_alone(check: Checker, body: str) -> None:
    before = "import requests\ndef again(note):\n    return None\n"
    assert charge(check, body, before).codes == []


def test_an_effect_around_a_block_is_as_good(check: Checker) -> None:
    """Checked on a real server: the block does not run when the effect has a note."""
    before = """
    import requests

    def pay(ctx):
        requests.post("https://bank")

    def again(note):
        return None
    """
    for body in (
        f'with {_EFFECT}:\n    requests.post("https://bank")',
        f'with lock, {_EFFECT} as effect:\n    for part in "ab":\n        pay(ctx)',
        f'effect = {_EFFECT}\nwith effect:\n    requests.post("https://bank")',
    ):
        assert charge(check, body, before).codes == [], body


def test_an_async_effect_around_a_block_is_as_good(check: Checker) -> None:
    code = f"""
    import httpx

    http = httpx.AsyncClient()

    def again(note):
        return None

    {_ORDERS.strip()}

    @orders.state("charge")
    async def charge(ctx):
        async with {_EFFECT}:
            await http.post("https://bank")
        return complete()
    """
    assert check(textwrap.dedent(code)).codes == []


def test_an_effect_says_nothing_about_calls_beside_its_block(check: Checker) -> None:
    before = "import requests\ndef again(note):\n    return None\n"
    beside = f'with {_EFFECT}:\n    pass\nrequests.post("https://bank")'
    assert ".call(" in charge(check, beside, before).only("FLOW101")["fix"]
    other = 'with ctx.budget("tokens", 5):\n    requests.post("https://bank")'
    assert charge(check, other, before).codes == ["FLOW101"]


# The key has to be right for the place


def test_a_state_that_comes_again_needs_the_round_in_the_key(check: Checker) -> None:
    code = """
        import stripe
        plans = flows.workflow(type="plan", initial_state="bill")

        @plans.state("bill")
        def bill(ctx):
            stripe.Charge.create(amount=100)
            return {}

        @plans.state("wait")
        def wait(ctx):
            return transition("{}") if ctx.payload else complete()
    """
    again = check(code.format('transition("wait", run_at_ms=1)', "bill")).only("FLOW101")
    assert "round" in again["fix"]
    once = check(code.format('transition("wait", run_at_ms=1)', "wait")).only("FLOW101")
    assert "round" not in once["fix"]


def test_a_step_that_may_run_from_its_own_state_is_no_round(check: Checker) -> None:
    diagnostic = check(
        """
        import stripe
        orders = flows.workflow(type="order", initial_state="new")

        @orders.state("charged")
        @orders.state("new")
        def new(ctx):
            ctx.step(name="c", run=lambda: stripe.Charge.create(amount=1), to_state="charged")
            return complete()
        """
    ).only("FLOW101")
    assert "round" not in diagnostic["fix"]


@pytest.mark.parametrize(
    "body",
    [
        "for item in ctx.payload:\n    stripe.Charge.create(amount=item)",
        "[stripe.Charge.create(amount=item) for item in ctx.payload]",
        "for item in ctx.payload:\n    pay(item)",
    ],
)
def test_a_call_in_a_loop_needs_the_item_in_the_key(check: Checker, body: str) -> None:
    before = "import stripe\ndef pay(item):\n    stripe.Charge.create(amount=item)\n"
    diagnostic = charge(check, body, before).only("FLOW101")
    assert "loop" in diagnostic["fix"]
    diagnostic = charge(check, "pay(1)", before).only("FLOW101")
    assert "loop" not in diagnostic["fix"]


def test_two_calls_of_a_state_need_two_keys(check: Checker) -> None:
    body = "stripe.Customer.create()\nstripe.Charge.create(amount=1)"
    result = charge(check, body, "import stripe\n")
    assert result.codes == ["FLOW101", "FLOW101"]
    assert all("each" in found["fix"] for found in result.data["diagnostics"])


@pytest.mark.parametrize(
    ("made", "started"),
    [
        (', partition_by=["shop"]', 'orders.start("order-1", attributes={"shop": "a"})'),
        ("", 'orders.start("order-1", partition_key="a")'),
        ("", 'flows.flow.create("order-1", type="order", state="charge", partition_key="a")'),
    ],
)
def test_ids_are_unique_only_in_their_partition(check: Checker, made: str, started: str) -> None:
    code = f"""
        import stripe
        orders = flows.workflow(type="order", initial_state="charge"{made})

        @orders.state("charge")
        def charge(ctx):
            stripe.Charge.create(amount=1)
            return complete()

        {started}
    """
    assert 'f"{ctx.partition_key}:{ctx.id}:charge"' in check(code).only("FLOW101")["fix"]


def test_the_context_may_have_another_name(check: Checker) -> None:
    diagnostic = check(
        """
        import stripe
        from ferricstore import Workflow, state

        class Orders(Workflow):
            type = "order"
            initial_state = "charge"

            @state("charge")
            def charge(self, flow):
                stripe.Charge.create(amount=1)
                return complete()
        """
    ).only("FLOW101")
    assert 'f"{flow.id}:charge"' in diagnostic["fix"]


def test_one_line_that_several_states_reach_is_told_once(check: Checker) -> None:
    diagnostic = check(
        """
        import requests
        orders = flows.workflow(type="order", initial_state="charge")

        def tell(ctx):
            requests.post("https://shop")

        @orders.state("charge")
        def charge(ctx):
            tell(ctx)
            return transition("ship")

        @orders.state("ship")
        def ship(ctx):
            tell(ctx)
            return complete()
        """
    ).only("FLOW101")
    assert diagnostic["state"] == "charge"
    assert '"ship"' in diagnostic["message"]
    # Two states with one key would be one request for the service.
    assert "each state" in diagnostic["fix"]


# FLOW102: a key that is new each time


@pytest.mark.parametrize(
    ("before", "key"),
    [
        ("import uuid", "str(uuid.uuid4())"),
        ("from uuid import uuid4", "uuid4().hex"),
        ("from uuid import uuid4 as new", 'f"{ctx.id}:{new()}"'),
        ("import uuid", "uuid.uuid1()"),
        ("import random", 'f"charge-{random.randint(1, 9)}"'),
        ("import secrets", "secrets.token_hex(8)"),
        ("import time", 'f"{ctx.id}:{time.time()}"'),
        ("from time import time_ns", "ctx.id + str(time_ns())"),
        ("from datetime import datetime", 'f"{ctx.id}:{datetime.now().isoformat()}"'),
        ("import datetime", "str(datetime.datetime.utcnow())"),
        ("from datetime import date", 'f"{ctx.id}:{date.today():%Y-%m}"'),
        ("from uuid import uuid4\ndef key():\n    return str(uuid4())", "key()"),
        ("from uuid import uuid4\nRUN = uuid4()", 'f"{ctx.id}:{RUN}"'),
        ("", 'f"{ctx.id}:{ctx.job.attempts}"'),
        ("", 'f"{ctx.id}:{ctx.lease_token}"'),
        ("", 'f"{ctx.id}:{ctx.job.fencing_token}"'),
    ],
)
@pytest.mark.parametrize(
    "call",
    [
        "stripe.Charge.create(amount=1, idempotency_key={})",
        'requests.post("https://bank", headers={{"Idempotency-Key": {}}})',
        "bank.pay(100, idempotency_key={})",
        "own(100, {})",
        'ctx.effect("pay", "payment", idempotency_key={}).call(bank.pay, 100)',
        "key_ = {}\nstripe.Charge.create(amount=1, idempotency_key=key_)",
    ],
)
def test_a_key_that_is_new_each_time(check: Checker, before: str, key: str, call: str) -> None:
    imports = (
        "import bank\nimport requests\nimport stripe\n"
        f"def own(total, idempotency_key):\n    pass\n{before}\n"
    )
    result = charge(check, call.format(key), imports)
    diagnostic = result.only("FLOW102")
    assert diagnostic["severity"] == "recommendation"
    assert result.exit_code == 0
    assert 'f"{ctx.id}:charge"' in diagnostic["fix"]


@pytest.mark.parametrize(
    ("before", "body"),
    [
        (
            "import uuid",
            f"bank.pay(1, idempotency_key=str(uuid.uuid5(SPACE, {_KEY})))",
        ),
        ("import uuid", "bank.pay(1, idempotency_key=str(uuid.UUID(ctx.id)))"),
        # The key is stored, and stays the same.
        (
            "from uuid import uuid4",
            'key = ctx.step(name="key", run=lambda: str(uuid4()), to_state="charge")\n'
            "bank.pay(1, idempotency_key=key)",
        ),
        ("", 'bank.pay(1, idempotency_key=ctx.value("key"))'),
        ("", 'bank.pay(1, idempotency_key=ctx.payload["key"])'),
        # The time is no part of the key.
        ("import time", f"bank.pay(1, at=time.time(), idempotency_key={_KEY})"),
        ("import uuid", "bank.pay(1, trace_id=uuid.uuid4())"),
        ("from me import uuid4", "bank.pay(1, idempotency_key=uuid4())"),
        ("", "bank.pay(1, idempotency_key=nobody_knows())"),
    ],
)
def test_a_key_that_stays_the_same(check: Checker, before: str, body: str) -> None:
    assert charge(check, body, f"import bank\n{before}\n").codes == []


# FLOW103: SQL that is not safe to repeat


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE accounts SET balance = balance - 100 WHERE id = %s",
        "update accounts set balance=balance+%s where id=%s",
        "UPDATE accounts SET balance = %s + balance",
        "UPDATE accounts AS a SET balance = a.balance - :total WHERE a.id = :id",
        "UPDATE bank.accounts SET note = 'x', balance = accounts.balance - 1",
        'UPDATE "accounts" SET "balance" = "balance" - 1',
        "UPDATE accounts SET balance = COALESCE(balance, 0) + 1",
        "UPDATE accounts SET balance = (balance - 1)",
        "UPDATE stock SET pieces = pieces - 1 WHERE id = 7 AND pieces > 0",
        "UPDATE a SET n = n + 1, version = version + 1 WHERE id = 7 AND version = %s",
        "WITH old AS (SELECT 1) UPDATE accounts SET balance = balance - 1",
        "UPDATE ONLY accounts SET balance = balance - 1",
        "-- take the money\nUPDATE accounts\nSET\n  balance = balance - 1",
        "SELECT 1; UPDATE accounts SET balance = balance - 1",
        "INSERT INTO n (k, n) VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET n = n.n + 1",
        "INSERT INTO n (k, n) VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET n = n.n + EXCLUDED.n",
        "INSERT INTO n (k, n) VALUES (1, 1) ON DUPLICATE KEY UPDATE n = n + 1",
    ],
)
def test_a_change_by_an_amount(check: Checker, sql: str) -> None:
    result = charge(check, f"db.execute({sql!r}, [1])", "import db\n")
    diagnostic = result.only("FLOW103")
    assert result.exit_code == 0
    assert diagnostic["severity"] == "recommendation"
    assert 'f"{ctx.id}:charge"' in diagnostic["fix"]
    assert "transaction" in diagnostic["fix"]
    assert "?" not in diagnostic["message"]


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO payments (total) VALUES (%s)",
        "insert into shop.payments values ($1) returning id",
        "INSERT INTO payments SELECT * FROM carts",
        "WITH c AS (SELECT 1) INSERT INTO payments SELECT * FROM c",
        "INSERT INTO notes (text) VALUES ('ON CONFLICT DO NOTHING')",
        "INSERT INTO notes (text) VALUES (1) -- ON CONFLICT DO NOTHING",
    ],
)
def test_an_insert_is_a_question(check: Checker, sql: str) -> None:
    result = charge(check, f"db.execute({sql!r})", "import db\n")
    diagnostic = result.only("FLOW103")
    assert "?" in diagnostic["message"]
    assert "payments" in diagnostic["message"] or "notes" in diagnostic["message"]
    assert "unique" in diagnostic["fix"]
    assert "ON CONFLICT DO NOTHING" in diagnostic["fix"]


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE orders SET state = 'paid' WHERE id = %s",
        "UPDATE orders SET total = price + tax",
        "UPDATE orders SET note = 'n = n + 1'",
        "UPDATE orders SET note = 1 -- n = n + 1",
        "UPDATE orders SET total = (SELECT sum(total) + 1 FROM lines)",
        "UPDATE orders SET seen = GREATEST(seen, %s)",
        "UPDATE orders SET seen = seen",
        # The second run finds no such row any more.
        "UPDATE a SET balance = balance - 1, state = 'paid' WHERE id = 7 AND state = 'open'",
        "UPDATE a SET balance = balance - 1, paid_at = now() WHERE id = 7 AND paid_at IS NULL",
        "INSERT INTO payments (id) VALUES (%s) ON CONFLICT DO NOTHING",
        "INSERT INTO payments (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n",
        "INSERT OR IGNORE INTO payments VALUES (?)",
        "INSERT OR REPLACE INTO payments VALUES (?)",
        "INSERT IGNORE INTO payments VALUES (?)",
        "REPLACE INTO payments VALUES (?)",
        "INSERT INTO payments (id) VALUES (1) ON DUPLICATE KEY UPDATE total = VALUES(total)",
        "INSERT INTO payments SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM payments WHERE id = 1)",
        "DELETE FROM carts WHERE id = %s",
        "SELECT total + 1 FROM orders",
        "CREATE TABLE IF NOT EXISTS n (n int)",
        "insert the card",
        "UPDATE",
        "INSERT INTO",
        "'",
        "",
    ],
)
def test_sql_that_is_left_alone(check: Checker, sql: str) -> None:
    assert charge(check, f"db.execute({sql!r})", "import db\n").codes == []


@pytest.mark.parametrize(
    ("before", "body", "found"),
    [
        ('ADD = "UPDATE a SET n = n + 1"', "db.cursor().execute(ADD)", True),
        ("from sqlalchemy import text", 'db.execute(text("UPDATE a SET n = n + 1"))', True),
        ("", 'db.executemany("UPDATE a SET n = n + 1", [])', True),
        ("", 'db.fetchval("INSERT INTO a VALUES (1) RETURNING id")', True),
        ("", 'db.execute(statement="UPDATE a SET n = n + 1")', True),
        ("", 'db.execute("UPDATE a " "SET n = n + 1")', True),
        ("", 'log.info("UPDATE a SET n = n + 1")', False),
        ("", 'db.execute(f"UPDATE {ctx.payload} SET n = n + 1")', False),
        ("", "db.execute(ctx.payload)", False),
        ("", "db.execute()", False),
    ],
)
def test_where_sql_is_read(check: Checker, before: str, body: str, found: bool) -> None:
    result = charge(check, body, f"import db\nimport log\n{before}\n")
    assert result.codes == (["FLOW103"] if found else [])


_SAVE = 'db.execute("INSERT INTO done (key) VALUES (%s) ON CONFLICT DO NOTHING", [ctx.id])'
_SAVE_PLAIN = 'db.execute("INSERT INTO done (key) VALUES (%s)", [ctx.id])'
_LOOK = 'db.execute("SELECT 1 FROM done WHERE key = %s", [ctx.id])'
_TAKE = 'db.execute("UPDATE accounts SET balance = balance - 100")'


@pytest.mark.parametrize(
    "body",
    [
        f"new = {_SAVE}.rowcount\nif new:\n    {_TAKE}",
        f"with db.transaction():\n    if {_SAVE}.rowcount:\n        {_TAKE}",
        f"new = {_SAVE}.rowcount\nif not new:\n    return complete()\n{_TAKE}",
        f"{_SAVE}\nif db.rowcount == 1:\n    {_TAKE}",
        f"answer = {_SAVE}\nnew = answer.rowcount\nif new:\n    {_TAKE}",
        f"if {_SAVE}.rowcount:\n    take()",
        f"if is_new(ctx):\n    {_TAKE}",
        "if is_new(ctx):\n    take()",
        # The unique constraint raises, and the code expects that.
        f"try:\n    {_SAVE_PLAIN}\n    {_TAKE}\nexcept UniqueViolation:\n    pass",
        f"try:\n    {_SAVE_PLAIN}\nexcept db.errors.UniqueViolation:\n    pass\nelse:\n    {_TAKE}",
        f"try:\n    {_SAVE_PLAIN}\nexcept (KeyError, db.IntegrityError):\n    return 1\n{_TAKE}",
        f"with suppress(UniqueViolation), db.transaction():\n    {_SAVE_PLAIN}\n    {_TAKE}",
        # It looks first. The lease keeps other workers away.
        f"if not {_LOOK}.fetchone():\n    {_SAVE_PLAIN}\n    {_TAKE}",
        f"row = {_LOOK}.fetchone()\nif row:\n    return complete()\n{_TAKE}\n{_SAVE_PLAIN}",
        f"{_LOOK}\nif db.fetchone() is None:\n    {_SAVE_PLAIN}",
        f"new = {_SAVE}.rowcount\n{_TAKE} if new else None",
        (
            f"if ctx.payload:\n    pass\nelse:\n    if not {_SAVE}.rowcount:\n        return 1\n"
            f"    {_TAKE}"
        ),
        # The statement looks itself.
        (
            'db.execute("WITH new AS (INSERT INTO done VALUES (%s) ON CONFLICT DO NOTHING '
            "RETURNING 1) UPDATE accounts SET balance = balance - 100 "
            'WHERE EXISTS (SELECT 1 FROM new)")'
        ),
    ],
)
def test_code_that_does_what_the_advice_says(check: Checker, body: str) -> None:
    before = f"""
        from contextlib import suppress
        import db
        from db.errors import UniqueViolation

        def take():
            {_TAKE}

        def is_new(ctx):
            return {_SAVE}.rowcount == 1
    """
    assert charge(check, body, before).codes == []


@pytest.mark.parametrize(
    "body",
    [
        # The key is saved, and nobody looks at the answer.
        f"{_SAVE}\n{_TAKE}",
        f"{_SAVE}\nif ctx.payload:\n    {_TAKE}",
        f"{_TAKE}\nif {_SAVE}.rowcount:\n    pass",
        f"new = {_SAVE}.rowcount\nif new:\n    print(new)\n{_TAKE}",
        f"new = {_SAVE}.rowcount\nprint(1 if new else 2)\n{_TAKE}",
        # What it looks at is the account, and not whether this was done.
        f'row = db.execute("SELECT balance FROM accounts").fetchone()\nif row:\n    {_TAKE}',
        f"try:\n    {_TAKE}\nexcept UniqueViolation:\n    pass",
        f"take()\nif {_SAVE}.rowcount:\n    take()",
    ],
)
def test_a_key_that_protects_nothing(check: Checker, body: str) -> None:
    before = f"""
        import db
        from db.errors import UniqueViolation

        def take():
            {_TAKE}
    """
    assert charge(check, body, before).codes == ["FLOW103"]


def test_the_advice_for_sql_fits_the_place(check: Checker) -> None:
    result = charge(check, f"for item in ctx.payload:\n    {_TAKE}", "import db\n")
    assert "loop" in result.only("FLOW103")["fix"]


# All of them


def test_a_recommendation_can_be_kept_quiet(check: Checker) -> None:
    body = """
        requests.post("https://log")  # flow: ignore FLOW101 a second line in the log is fine
        requests.post(
            "https://log",
        )  # flow: ignore FLOW101
        db.execute("INSERT INTO log VALUES (1)")  # flow: ignore FLOW103
        bank.pay(idempotency_key=uuid4())  # flow: ignore FLOW102
    """
    before = "import bank\nimport db\nimport requests\nfrom uuid import uuid4\n"
    result = charge(check, body, before)
    assert result.codes == []
    assert result.data["suppressed"] == 4


def test_a_bare_ignore_hides_no_recommendation(check: Checker) -> None:
    body = 'requests.post("https://log")  # flow: ignore'
    assert charge(check, body, "import requests\n").codes == ["FLOW000", "FLOW101"]


def test_recommendations_do_not_fail_a_run(
    check: Checker, capsys: pytest.CaptureFixture[str]
) -> None:
    charge(check, 'requests.post("https://bank")', "import requests\n")
    assert main([str(check.root)]) == 0
    printed = capsys.readouterr().out
    assert "recommendation FLOW101" in printed
    assert "1 workflow, 0 errors, 0 warnings, 1 recommendation, 0 suppressed" in printed
    assert main(["--json", str(check.root)]) == 0
    [found] = json.loads(capsys.readouterr().out)["diagnostics"]
    assert set(found) == {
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


def test_the_code_of_the_task(check: Checker) -> None:
    """The way to save a key that the guide shows has no recommendation left."""
    before = "import db\n"
    body = """
        with db.transaction():
            new = db.execute(
                "INSERT INTO done_steps (key) VALUES (%s) ON CONFLICT DO NOTHING",
                [f"{ctx.id}:charge"],
            ).rowcount
            if new:
                db.execute("UPDATE accounts SET balance = balance - 100 WHERE id = 1")
    """
    assert charge(check, body, before).codes == []


def test_helpers_that_call_each_other_many_times_are_read_once(check: Checker) -> None:
    """Twelve helpers that call the next one four times make sixteen million ways to the SQL."""
    helpers = "".join(
        f"def step_{n}(db):\n" + f"    step_{n + 1}(db)\n" * 4 + "\n" for n in range(12)
    )
    last = 'def step_12(db):\n    db.execute("UPDATE wallets SET total = total + 1")\n\n'
    handler = '@orders.state("charge")\ndef charge(ctx):\n    step_0(db)\n    return complete()\n'
    path = check.write("app.py", IMPORTS + _ORDERS + helpers + last + handler)

    command = [sys.executable, "-m", "ferricstore.check", "--json", str(path)]
    done = subprocess.run(command, capture_output=True, text=True, timeout=20, check=True)

    assert [found["code"] for found in json.loads(done.stdout)["diagnostics"]] == ["FLOW103"]


@pytest.mark.parametrize(
    ("chain", "call"),
    [
        ("h{n} = {{**h{before}}}", 'requests.post("https://bank", headers=h{last})'),
        ("h{n} = h{before}.copy()", 'requests.post("https://bank", headers=h{last})'),
        ("h{n} = str(h{before})", 'requests.post("https://bank", idempotency_key=h{last})'),
        ("h{n} = open(h{before})", 'h{last}.post("https://bank")'),
        ("def h{n}():\n        return h{before}()", 'h{last}().post("https://bank")'),
    ],
)
def test_a_very_long_chain_of_names_is_no_crash(check: Checker, chain: str, call: str) -> None:
    lines = [chain.format(n=n, before=n - 1) for n in range(1, 400)]
    body = "\n    ".join(["h0 = {}", *lines, call.format(last=399)])
    result = charge(check, "pay()", f"import requests\ndef pay():\n    {body}\n")
    assert result.exit_code == 0

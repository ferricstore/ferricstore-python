<!-- examples run on: ferricstore2 -->
# Security

Whoever reaches the server can read your Flows and create work for your workers. This page
says how to keep others out, how to give each program only what it needs, and what not to put
into a Flow.

## The short list

1. Listen on a private network, or use `ferrics://` and `https://`. See
   [Encrypt](transports.md#encrypt).
2. Switch the user `default` off. A new server lets everybody in as `default`, without a
   password.
3. Give each program a user of its own, with only the commands and partitions it needs.
4. Take passwords from the environment or a secret store, not from the code.
5. Keep secrets out of payloads and logs, or encrypt them.

## A user for each program

The web server creates e-mails for the shops, and a worker sends them. Neither has to delete
a policy or read another tenant's orders. Make a user for yourself first, and switch `default`
off, which is the user of everybody who does not name one:

```python
from ferricstore import FlowClient

address = "ferric://127.0.0.1:6388"

first = FlowClient.from_url(address)
first.acl_set_user("admin", ["on", ">admin-secret", "+@all", "~*"])
first.close()

admin = FlowClient.from_url(address, username="admin", password="admin-secret")
admin.acl_set_user("default", ["off"])
admin.acl_set_user("web", ["on", ">web-secret", "~shop-*", "+FLOW.CREATE", "+FLOW.GET"])
admin.acl_set_user(
    "mailer",
    [
        "on",
        ">mailer-secret",
        "~shop-*",
        "+FLOW.CLAIM_DUE",
        "+FLOW.COMPLETE",
        "+FLOW.RETRY",
        "+FLOW.FAIL",
        "+FLOW.EXTEND_LEASE",
    ],
)

web = FlowClient.from_url(address, username="web", password="web-secret")
web.create("email-1", type="email", partition_key="shop-7", payload="welcome")
```

As soon as one user has a password, the server asks **every** new connection to sign in, and
answers `NOAUTH` to those that do not. A change to a user closes that user's own connections.

What a user may not do is refused, and nothing happens:

```python
from ferricstore import FerricStoreError

try:
    web.create("email-2", type="email", partition_key="bank-1")
except FerricStoreError as error:
    print(str(error).split()[0])

try:
    web.claim_flows("email", worker="web", partition_key="shop-7")
except FerricStoreError as error:
    print(str(error).split()[0])
```

```text
NOPERM
NOPERM
```

| Rule | What it does |
| --- | --- |
| `on`, `off` | The user may sign in, or not. A new user is `off`. |
| `>secret` | Sets the password. |
| `+FLOW.CREATE`, `-FLOW.CREATE` | Allows or denies one command. |
| `+@flow`, `+@all` | Allows a group of commands, or all. |
| `~shop-*` | May touch Flows whose partition begins so; for a Flow without a partition, whose id does. `~*` is all. |
| `%R~shop-*` | May only read those. |

A high-level worker may send more commands than you think of, such as `FLOW.COMPLETE_MANY`.
Begin with `+@flow` and the right partitions, and take away what you do not want.

`acl_list_users()` shows who there is, and `acl_del_user(name)` removes one.

## Temporary logins

Needs `ferricstore2` 0.2.17 or newer.

When autoscalers, serverless jobs, or ephemeral worker pools start up, issuing a static ACL
user for each worker leaves long-lived passwords behind. Instead, let a controller issue a
short-lived **temporary login** scoped to specific Flow types, partitions, and commands.

```python
login = admin.issue_temporary_login(
    ttl_seconds=60,
    max_seconds=3600,
    name="mailer",
    types=("email",),
    rules=("~shop-*", "+@worker"),
)
print(login.can_self_renew, "[REDACTED]" in repr(login))

listed = admin.list_temporary_logins()
print(any(item.username == login.username for item in listed))

renewed = admin.renew_temporary_login(login.username, ttl_seconds=120)
print(renewed.expires_at_ms >= login.expires_at_ms)

print(admin.revoke_temporary_logins(login.username))
```

```text
True True
True
True
1
```

- **Password redaction**: `TemporaryLogin.__repr__` and `__str__` always mask `password` as
  `"[REDACTED]"` so credentials never leak into logs or tracebacks.
- **Least privilege**: scope each login with `types=(...)` and partition/command `rules=(...)`.
  A temporary login cannot escalate privileges or run `ACL WHOAMI`.
- **Automatic worker self-renewal**: when issued with `max_seconds`, workers connecting with
  `login.username` and `login.password` automatically renew the login in the background and
  drain cleanly when `max_expires_at_ms` is reached. See
  [Queue Workers](worker.md#temporary-logins-and-automatic-self-renewal).
- **Cluster support**: any member of a cluster accepts `issue_temporary_login`,
  `renew_temporary_login`, `list_temporary_logins`, and `revoke_temporary_logins`.

## Over HTTP

`username` and `password` are sent as HTTP Basic authentication, and only to an `https://`
address: for a plain `http://` one, `from_url` refuses them. A `bearer_token` is for a gateway
in front of the server that knows it. It is not a FerricStore user.

Standard HTTP redirects remain enabled, and the password or token goes along. So make sure that
every redirect destination of your gateway is one you trust, and that none leads from
`https://` to `http://`.

## Sensitive data

The server keeps payloads, values, results and errors as the bytes you gave it. It does not
encrypt them, and they stay for 7 days after the Flow has ended, or as long as you said.

- **Do not store what you do not need.** Put the customer's id into the payload, and let the
  handler read the address from your database.
- **Encrypt what you must store.** A [codec of your own](codecs.md#your-own-codec) can do that
  for all payloads and values.
- **Ids, partitions, states and attributes are not secret.** They go through no codec, and
  appear in logs, metrics and queries. An e-mail address does not belong there.
- **Error texts are stored too.** An exception that names a password keeps it in the Flow.
- Do not log lease tokens: whoever has one can finish the Flow.
- To forget a Flow soon after its end, give it a short `retention_ttl_ms`.

## Report a weakness

Please do not open a public issue. [SECURITY.md](../SECURITY.md) says how to reach us.

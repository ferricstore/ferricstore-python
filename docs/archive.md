# Archive: keeping finished Flows in S3

A finished Flow is deleted from the node when its retention ends. A Flow type whose policy
names an archive class is written to compressed packs in an S3-compatible bucket first, and
only removed from the node after the bucket confirms the pack. Requires `ferricstore2` 0.2.18
or newer configured with an archive bucket (`FERRICSTORE_ARCHIVE_URL` and
`FERRICSTORE_ARCHIVE_CLASSES`).

`client.get(...)` **never** falls back to the archive, so hot reads stay fast. Call the
explicit `archive_*` methods whenever a Flow may have aged past live retention.

| Task | Method (sync & async) |
| --- | --- |
| Enable or clear archiving on a type | `install_policy(..., archive="audit")` / `archive=None` |
| Inspect archive health, counts and backlog | `archive_status(objects=False)` |
| Read one archived Flow (with optional history) | `archive_get(flow_id, ...)` |
| Page through archived Flows of a type | `archive_list(flow_type, ...)` |
| Stream all unique archived Flows of a type | `iter_archive_list(...)` / `aiter_archive_list(...)` |
| Restore an archived Flow back onto the node | `archive_restore(flow_id, ...)` |
| Permanently erase a Flow from all packs | `archive_erase(flow_id, ...)` |

## Configure archiving on a type policy

`archive` is a type-level policy setting (1–32 lowercase ASCII letters, digits, or `-`).
Omit `archive` on unrelated policy updates so the existing setting stays intact, or pass
`archive=None` to stop archiving new Flows of that type.

<!-- not run: requires ferricstore2 started with an S3 archive store -->
```python
from ferricstore import FlowClient, JsonCodec

client = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())

# Enable archiving into the "audit" class (configured on the server)
policy = client.install_policy("invoice", retention_ttl_ms=86_400_000, archive="audit")
print(policy.archive)

# Unrelated updates leave archive intact
policy = client.install_policy("invoice", max_releases=50)
print(policy.archive)

# Explicitly stop archiving future Flows of this type
policy = client.install_policy("invoice", archive=None)
print(policy.archive)
```

## Check archive status

`archive_status()` routes to the cluster leader and works even on nodes started without an
archive bucket (`status.configured is False`):

<!-- not run: requires a live client session -->
```python
status = client.archive_status(objects=True)
print(status.configured, status.last_error)
for entry in status.classes:
    print(entry.archive_class, entry.packs, entry.flows, entry.waiting)
```

## Read an archived Flow

`archive_get()` decodes payload, result, error, and named values with the client's codec just
like `get()`, and returns `None` only when no pack contains the Flow. Bucket or unreadable-pack
errors are always raised — never converted into `None`.

<!-- not run: requires an S3 archive store -->
```python
archived = client.archive_get("invoice-7", partition_key="acme", history=20)
if archived is not None:
    print(archived.state, archived.payload, archived.archive.archive_class, archived.archive.pack)
    print("history events:", len(archived.history or []))
```

## List and iterate archived Flows

`archive_list()` scans at most 64 packs per call and may return an empty page with a non-`None`
`cursor` while scanning older packs. Always continue until `page.cursor is None`, or use
`iter_archive_list()` (async: `aiter_archive_list()`), which pages to completion and
deduplicates `(partition_key, id, version)` entries automatically:

<!-- not run: requires an S3 archive store -->
```python
for summary in client.iter_archive_list("invoice", partition_key="acme", state="completed"):
    print(summary.id, summary.finished_at_ms, summary.archive_class, summary.pack)
```

## Restore a Flow back to the live node

`archive_restore()` brings a finished Flow back onto the live node (with its history and
referenced values) so you can query or rewind it. The Flow remains in the archive as well.

<!-- not run: requires an S3 archive store -->
```python
restored = client.archive_restore(
    "invoice-7",
    partition_key="acme",
    retention_ttl_ms=86_400_000,
)
live = client.get(restored.id, partition_key="acme", payload=True)
```

## Erase a Flow permanently

`archive_erase()` rewrites every pack containing the Flow without it and deletes the old pack
objects. It cannot be undone.

- `timeout` defaults to `60.0` seconds because rewriting packs takes longer than normal commands.
- The SDK **never** retries `archive_erase` automatically and never treats an error or timeout
  as complete. If it raises, call `archive_erase` again once the underlying cause is resolved.
- Check `result.node`: `None` means nothing remains on the live node, `"finished"` means the
  live Flow is still in retention and marked not to archive, and `"running"` means the Flow is
  still active and must be erased again after it finishes.

<!-- not run: requires an S3 archive store -->
```python
erased = client.archive_erase("invoice-7", partition_key="acme", timeout=120.0)
print(erased.flows, erased.packs, erased.node)
```

## See also

- [History](history.md): inspect events and rewind live Flows.
- [The client, call by call](client.md): all `FlowClient` and `AsyncFlowClient` methods.
- [Async APIs](async.md): `AsyncFlowClient` equivalents (`aiter_archive_list`, etc.).

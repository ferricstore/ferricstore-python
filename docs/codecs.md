# Payload Codecs

The server keeps payloads, results and values as bytes and does not look into them. A *codec*
turns your Python values into bytes and back. You choose it once, for the client, and it must
be the same in the program that creates a Flow and in the worker.

| Codec | You give | You get back | Use it for |
| --- | --- | --- | --- |
| `RawCodec`, the default | `bytes`, `str`, `None` | `bytes`, `None` | Data that is bytes already. |
| `JsonCodec` | What `json` can write | The same | Nearly everything else. Programs in other languages can read it. |
| Your own | Anything | Anything | Schemas, compression, encryption. |

```python
from ferricstore import JsonCodec, QueueClient

address = "ferric://127.0.0.1:6388"

plain = QueueClient.from_url(address)
plain.queue(type="note").enqueue("note-1", payload="hello")
plain.queue(type="note").worker(block_ms=1_000).run_once(lambda job: print(job.payload))

rich = QueueClient.from_url(address, codec=JsonCodec())
rich.queue(type="note").enqueue("note-2", payload={"text": "hello", "stars": 3})
rich.queue(type="note").worker(block_ms=1_000).run_once(lambda job: print(job.payload["stars"]))
```

```text
b'hello'
3
```

The codec is used for payloads, results, errors, named values and reasons. Ids, states and
[attributes](data.md#attributes) do not go through it: the server has to understand those.

## Your own codec

A codec is any object with `encode` and `decode`. This one keeps large JSON small:

```python
import json
import zlib


class ZipJsonCodec:
    def encode(self, value):
        return zlib.compress(json.dumps(value).encode())

    def decode(self, value):
        return None if value is None else json.loads(zlib.decompress(value))


small = QueueClient.from_url(address, codec=ZipJsonCodec())
small.queue(type="report").enqueue("report-1", payload={"lines": ["same line"] * 10_000})
small.queue(type="report").worker(block_ms=1_000).run_once(
    lambda job: print(len(job.payload["lines"]))
)
print(small.get("report-1").payload_size, "bytes stored")
```

```text
10000
... bytes stored
```

Do the same for Protobuf (`SerializeToString`, `ParseFromString`), MessagePack or encryption.

- `decode` must accept `None`: it means that there is no value.
- `decode` gets bytes from every Flow of the type, also from old ones. Before you change the
  format, teach `decode` to read both.
- If `encode` raises, nothing is sent. If the *result* of a queue handler cannot be encoded,
  the error ends the worker after the work was done. Return only what your codec can write.

## See also

- [Payloads and values](data.md): how large, and where to keep what.
- [Security](security.md#sensitive-data): when payloads hold secrets.

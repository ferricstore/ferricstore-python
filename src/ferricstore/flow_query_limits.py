"""The limits of a Flow query, which the server sets and the client checks first."""

from __future__ import annotations

from typing import Final

# Stable FQL1 language and native request bounds shared by every SDK query path.
#: The longest query text, in bytes.
FLOW_QUERY_MAX_BYTES: Final = 16 * 1024
#: The most words, names, numbers and signs in a query.
FLOW_QUERY_MAX_TOKENS: Final = 256
#: The most parameters of a query.
FLOW_QUERY_MAX_PARAMETERS: Final = 64
#: The longest name of a parameter, in bytes.
FLOW_QUERY_MAX_PARAMETER_NAME_BYTES: Final = 128
#: The most conditions joined with ``AND``.
FLOW_QUERY_MAX_PREDICATES: Final = 12
#: The most values in one ``IN (...)``.
FLOW_QUERY_MAX_IN_VALUES: Final = 20
#: The most fields in ``ORDER BY``.
FLOW_QUERY_MAX_ORDER_FIELDS: Final = 2
#: The most fields a query can name after ``RETURN``.
FLOW_QUERY_MAX_RETURN_FIELDS: Final = 32
#: The highest ``LIMIT``. Read more with the cursor of the page.
FLOW_QUERY_MAX_RESULTS: Final = 100
#: The longest partition key, in bytes.
FLOW_QUERY_MAX_PARTITION_BYTES: Final = 65_535
# No legal FQL1 bound binary can exceed the partition-key wire ceiling.
#: The longest value of a parameter, in bytes.
FLOW_QUERY_MAX_PARAMETER_VALUE_BYTES: Final = FLOW_QUERY_MAX_PARTITION_BYTES
# Partitioned state keys reserve 52 bytes for ``f:{sha256-tag}:s:``.
#: The longest Flow id a query can look for, in bytes.
FLOW_QUERY_MAX_RUN_ID_BYTES: Final = FLOW_QUERY_MAX_PARTITION_BYTES - 52
#: The longest value a field is compared with, in bytes.
FLOW_QUERY_MAX_FIELD_VALUE_BYTES: Final = 1_024
#: The longest name of an attribute or of a state metadata entry, in bytes.
FLOW_QUERY_MAX_METADATA_NAME_BYTES: Final = 64
#: The longest state name in ``state_meta[...]``, in bytes.
FLOW_QUERY_MAX_STATE_NAME_BYTES: Final = 64
#: The shortest cursor a server gives, in bytes.
FLOW_QUERY_MIN_CURSOR_BYTES: Final = 16
#: The longest cursor a server gives, in bytes.
FLOW_QUERY_MAX_CURSOR_BYTES: Final = 4_096


__all__ = [
    "FLOW_QUERY_MAX_BYTES",
    "FLOW_QUERY_MAX_CURSOR_BYTES",
    "FLOW_QUERY_MAX_FIELD_VALUE_BYTES",
    "FLOW_QUERY_MAX_IN_VALUES",
    "FLOW_QUERY_MAX_METADATA_NAME_BYTES",
    "FLOW_QUERY_MAX_ORDER_FIELDS",
    "FLOW_QUERY_MAX_PARAMETERS",
    "FLOW_QUERY_MAX_PARAMETER_NAME_BYTES",
    "FLOW_QUERY_MAX_PARAMETER_VALUE_BYTES",
    "FLOW_QUERY_MAX_PARTITION_BYTES",
    "FLOW_QUERY_MAX_PREDICATES",
    "FLOW_QUERY_MAX_RESULTS",
    "FLOW_QUERY_MAX_RETURN_FIELDS",
    "FLOW_QUERY_MAX_RUN_ID_BYTES",
    "FLOW_QUERY_MAX_STATE_NAME_BYTES",
    "FLOW_QUERY_MAX_TOKENS",
    "FLOW_QUERY_MIN_CURSOR_BYTES",
]

from __future__ import annotations

import asyncio
import os
import ssl
import time
import uuid

import pytest

from ferricstore import AsyncFlowClient, FerricStoreError, FlowClient, RawCodec

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_SECURITY_INTEGRATION") != "1",
    reason="set FERRICSTORE_SECURITY_INTEGRATION=1 to run TLS/auth integration tests",
)


def _tls_url() -> str:
    return os.environ.get("FERRICSTORE_TLS_URL", "ferrics://127.0.0.1:56421")


def _plain_url() -> str:
    return os.environ.get("FERRICSTORE_PLAIN_URL", "ferric://127.0.0.1:56420")


def _context() -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=os.environ["FERRICSTORE_TLS_CA_FILE"])
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


def test_tls_verification_and_plaintext_rejection() -> None:
    trusted = FlowClient.from_url(_tls_url(), ssl_context=_context(), timeout=1.0)
    try:
        assert trusted.ping() in {b"PONG", "PONG"}
    finally:
        trusted.close()

    untrusted: FlowClient | None = None
    try:
        with pytest.raises((FerricStoreError, OSError)):
            untrusted = FlowClient.from_url(_tls_url(), timeout=0.5)
            untrusted.ping()
    finally:
        if untrusted is not None:
            untrusted.close()

    plaintext: FlowClient | None = None
    try:
        with pytest.raises((FerricStoreError, OSError, TimeoutError)):
            plaintext = FlowClient.from_url(_plain_url(), timeout=0.5)
            plaintext.ping()
    finally:
        if plaintext is not None:
            plaintext.close()


def test_tls_acl_authentication_and_authorization_for_sync_and_async_clients() -> None:
    suffix = uuid.uuid4().hex
    username = f"sdk-user-{suffix}"
    readonly = f"sdk-readonly-{suffix}"
    secret = f"secret-{suffix}"
    key = f"sdk-security:{suffix}"
    large_value = b"x" * (65 * 1024)
    query_id = f"{key}:query:flow"
    query_partition = f"{key}:query:partition"
    query_type = f"python-sdk-security-query-{suffix}"
    sync_large_id = f"{key}:large:sync"
    async_large_id = f"{key}:large:async"
    admin = FlowClient.from_url(_tls_url(), codec=RawCodec(), ssl_context=_context(), timeout=2.0)
    try:
        admin.acl_set_user(username, ["on", f">{secret}", "~*", "+@all"])
        admin.acl_set_user(
            readonly,
            [
                "on",
                f">{secret}",
                f"~{key}*",
                "-@all",
                "+ping",
                "+shards",
                "+subscribe_events",
                "+flow.get",
                "+flow.query",
                "+flow.query.explain",
            ],
        )
        admin.create(
            query_id,
            type=query_type,
            state="ready",
            partition_key=query_partition,
            payload=b"secured",
            now_ms=int(time.time() * 1000),
            idempotent=True,
        )

        authenticated = FlowClient.from_url(
            _tls_url(),
            codec=RawCodec(),
            username=username,
            password=secret,
            ssl_context=_context(),
            timeout=2.0,
        )
        try:
            assert authenticated.ping() in {b"PONG", "PONG"}
            fetched = authenticated.get(query_id, partition_key=query_partition, payload=True)
            assert fetched is not None
            assert fetched.payload == b"secured"
            authenticated.create(
                sync_large_id,
                type=query_type,
                state="ready",
                partition_key=query_partition,
                payload=large_value,
                idempotent=True,
            )
            large_record = authenticated.get(
                sync_large_id,
                partition_key=query_partition,
            )
            assert large_record is not None
            assert large_record.payload_ref is not None
            assert authenticated.value_mget([large_record.payload_ref]) == [large_value]
        finally:
            authenticated.close()

        denied = FlowClient.from_url(
            _tls_url(),
            codec=RawCodec(),
            username=readonly,
            password=secret,
            ssl_context=_context(),
            timeout=2.0,
        )
        try:
            readonly_record = denied.get(query_id, partition_key=query_partition)
            assert readonly_record is not None
            assert readonly_record.state == "ready"
            with pytest.raises(FerricStoreError):
                denied.create(
                    f"{key}:denied:flow",
                    type=query_type,
                    state="ready",
                    partition_key=query_partition,
                )

            query = (
                "FROM runs WHERE partition_key = @partition AND type = @type "
                "AND state = @state ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS"
            )
            params = {"partition": query_partition, "type": query_type, "state": "ready"}
            result = denied.query(query, params)
            assert result.records is not None
            assert len(result.records) >= 1
            assert denied.explain(query, params).status == "planned"

            denied_params = {
                "partition": f"sdk-security-denied:{suffix}:partition",
                "type": query_type,
                "state": "ready",
            }
            with pytest.raises(FerricStoreError):
                denied.query(query, denied_params)
            with pytest.raises(FerricStoreError):
                denied.explain(query, denied_params)
            with pytest.raises(FerricStoreError):
                denied.query_indexes()
        finally:
            denied.close()

        wrong: FlowClient | None = None
        try:
            with pytest.raises(FerricStoreError):
                wrong = FlowClient.from_url(
                    _tls_url(),
                    username=username,
                    password="wrong-secret",
                    ssl_context=_context(),
                    timeout=1.0,
                )
                wrong.ping()
        finally:
            if wrong is not None:
                wrong.close()

        async def exercise_async() -> None:
            client = AsyncFlowClient.from_url(
                _tls_url(),
                codec=RawCodec(),
                username=username,
                password=secret,
                ssl_context=_context(),
                timeout=2.0,
            )
            try:
                assert await client.ping() in {b"PONG", "PONG"}
                fetched_async = await client.get(
                    query_id,
                    partition_key=query_partition,
                    payload=True,
                )
                assert fetched_async is not None
                assert fetched_async.payload == b"secured"
                await client.create(
                    async_large_id,
                    type=query_type,
                    state="ready",
                    partition_key=query_partition,
                    payload=large_value,
                    idempotent=True,
                )
                large_async = await client.get(
                    async_large_id,
                    partition_key=query_partition,
                )
                assert large_async is not None
                assert large_async.payload_ref is not None
                assert await client.value_mget([large_async.payload_ref]) == [large_value]
                query_result = await client.query(
                    query,
                    params,
                    deadline_ms=int(time.time() * 1000) + 10_000,
                )
                assert query_result.records is not None
                assert len(query_result.records) >= 3
                assert (await client.explain(query, params)).status == "planned"
                assert (await client.explain_analyze(query, params)).status == "executed"
                assert (await client.query_indexes()).indexes
            finally:
                await client.close()

        asyncio.run(exercise_async())
    finally:
        try:
            admin.acl_del_user(username)
            admin.acl_del_user(readonly)
        finally:
            admin.close()

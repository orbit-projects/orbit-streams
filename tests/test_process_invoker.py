"""Contract checks for a host implementing the public process invocation seam."""

from __future__ import annotations

import asyncio
from typing import cast

import pytest

from orbit_streams import ProcessInvoker, ProcessStreamProcessor, StreamRecord


class _LocalProcessHost:
    """Deterministic host fake that applies the stream capability operation."""

    async def invoke(
        self,
        method: str,
        request: object,
        response: object,
        *,
        timeout: float | None = None,
    ) -> object:
        from orbit_streams.v1 import stream_processing_pb2

        assert method == "/orbit.streams.v1.BatchProcessor/Process"
        assert timeout == 2
        assert isinstance(request, stream_processing_pb2.StreamBatch)
        assert isinstance(response, stream_processing_pb2.StreamBatch)
        response.CopyFrom(request)
        for record in response.records:
            record.value += b"-host"
        return response


@pytest.mark.asyncio
async def test_process_adapter_uses_host_contract_for_concurrent_batches() -> None:
    host = cast(ProcessInvoker, _LocalProcessHost())
    processor = ProcessStreamProcessor(host, request_timeout=2)
    batches = await asyncio.gather(
        *(
            processor.process((StreamRecord(f"event-{index}", b"payload", 42),))
            for index in range(16)
        )
    )

    assert [batch[0].value for batch in batches] == [b"payload-host"] * 16
    await processor.aclose()
    with pytest.raises(RuntimeError, match="closed"):
        await processor.process((StreamRecord("closed", b"payload", 42),))

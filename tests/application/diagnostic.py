# Copyright (c) 2020 OpenCyphal
# This software is distributed under the terms of the MIT License.
# Author: Pavel Kirienko <pavel@opencyphal.org>

import re
import typing
from typing import Dict
import asyncio
import inspect
import logging
from unittest.mock import patch
import pytest
import pycyphal
from pycyphal.transport.loopback import LoopbackTransport

pytestmark = pytest.mark.asyncio


async def _unittest_slow_diagnostic_subscriber(
    compiled: typing.List[pycyphal.dsdl.GeneratedPackageInfo], caplog: typing.Any
) -> None:
    from pycyphal.application import make_node, NodeInfo, diagnostic, make_registry
    from uavcan.time import SynchronizedTimestamp_1_0

    assert compiled
    asyncio.get_running_loop().slow_callback_duration = 1.0

    node = make_node(
        NodeInfo(),
        make_registry(None, typing.cast(Dict[str, bytes], {})),
        transport=LoopbackTransport(2222),
    )
    node.start()
    pub = node.make_publisher(diagnostic.Record)
    diagnostic.DiagnosticSubscriber(node)

    caplog.clear()
    await pub.publish(
        diagnostic.Record(
            timestamp=SynchronizedTimestamp_1_0(123456789),
            severity=diagnostic.Severity(diagnostic.Severity.INFO),
            text="Hello world!",
        )
    )
    await asyncio.sleep(1.0)
    print("Captured log records:")
    for lr in caplog.records:
        print("   ", lr)
        assert isinstance(lr, logging.LogRecord)
        pat = r"uavcan\.diagnostic\.Record: node=2222 severity=2 ts_sync=123\.456789 ts_local=\S+:\nHello world!"
        if lr.levelno == logging.INFO and re.match(pat, lr.message):
            break
    else:
        assert False, "Expected log message not captured"

    pub.close()
    node.close()
    await asyncio.sleep(1.0)  # Let the background tasks terminate.


@pytest.mark.parametrize("worker_loop", [False, True])
async def _unittest_slow_diagnostic_publisher_from_thread(
    compiled: typing.List[pycyphal.dsdl.GeneratedPackageInfo], worker_loop: bool
) -> None:
    from pycyphal.application import make_node, NodeInfo, diagnostic, make_registry

    assert compiled
    publish_loops: typing.List[asyncio.AbstractEventLoop] = []

    class Publisher(diagnostic.DiagnosticPublisher):
        async def _publish(self, record: diagnostic.Record) -> None:
            publish_loops.append(asyncio.get_running_loop())
            await super()._publish(record)

    registry = make_registry(None, typing.cast(Dict[str, bytes], {}))
    with make_node(NodeInfo(), registry, transport=LoopbackTransport(2222)) as node:
        sub = node.make_subscriber(diagnostic.Record)
        logger = logging.Logger("worker")
        logger.addHandler(Publisher(node))

        async def log_from_loop() -> None:
            logger.warning("From another thread")

        if worker_loop:
            await asyncio.to_thread(asyncio.run, log_from_loop())
        else:
            await asyncio.to_thread(logger.warning, "From another thread")
        received = await sub.receive_for(1.0)
        assert publish_loops == [asyncio.get_running_loop()]
        assert received is not None
        msg, _ = received
        assert msg.text.tobytes() == b"worker: From another thread"
        assert msg.severity.value == diagnostic.Severity.WARNING
    await asyncio.sleep(1.0)  # Let the background tasks terminate.


async def _unittest_diagnostic_publisher_recovers_from_create_task_failure(
    compiled: typing.List[pycyphal.dsdl.GeneratedPackageInfo],
) -> None:
    from pycyphal.application import make_node, NodeInfo, diagnostic, make_registry

    assert compiled
    loop = asyncio.get_running_loop()
    registry = make_registry(None, typing.cast(Dict[str, bytes], {}))
    with make_node(NodeInfo(), registry, transport=LoopbackTransport(2222)) as node:
        sub = node.make_subscriber(diagnostic.Record)
        logger = logging.Logger("diagnostic-recovery")
        logger.addHandler(diagnostic.DiagnosticPublisher(node))

        # Run the first scheduling callback directly so the injection cannot affect unrelated loop tasks.
        with patch.object(loop, "call_soon_threadsafe") as schedule:
            logger.warning("Rejected")
        schedule.assert_called_once()
        scheduled = schedule.call_args
        assert scheduled is not None
        with patch.object(loop, "create_task", side_effect=RuntimeError("task creation refused")) as create_task:
            with pytest.raises(RuntimeError, match="task creation refused"):
                scheduled.args[0]()
        create_task.assert_called_once()
        attempted = create_task.call_args
        assert attempted is not None
        publication = attempted.args[0]
        try:
            assert inspect.getcoroutinestate(publication) == inspect.CORO_CLOSED
        finally:
            publication.close()  # Avoid leaking a coroutine if the assertion fails.

        logger.warning("Published after rejection")
        msg = await sub.get(1.0)
        assert msg is not None
        assert msg.text.tobytes() == b"diagnostic-recovery: Published after rejection"
    await asyncio.sleep(0)  # Let cancelled tasks finish.

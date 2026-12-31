# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Polling iterators for StreamTableScan."""

import asyncio
import time


def _acknowledge(scan):
    if scan._pending is not None:
        _, checkpoint = scan._pending
        scan.notify_checkpoint_complete(checkpoint)
        scan._pending = None


def _poll(scan, owner):
    _acknowledge(scan)
    before = scan.checkpoint()
    plan = scan.plan()
    after = scan.checkpoint()
    if after is not None and (plan is not None or after != before):
        scan._pending = owner, after
        if plan is None:
            # Filtered snapshots advance the cursor without yielding any rows.
            _acknowledge(scan)
    return plan


def _cancel(scan, owner):
    if scan._pending is not None and scan._pending[0] is owner:
        scan._pending = None


async def stream(scan):
    owner = object()
    while True:
        plan = _poll(scan, owner)
        if plan is None:
            await asyncio.sleep(scan.poll_interval)
            continue
        try:
            yield plan
        except (GeneratorExit, asyncio.CancelledError):
            _cancel(scan, owner)
            raise


def stream_sync(scan):
    owner = object()
    while True:
        plan = _poll(scan, owner)
        if plan is None:
            time.sleep(scan.poll_interval)
            continue
        try:
            yield plan
        except GeneratorExit:
            _cancel(scan, owner)
            raise

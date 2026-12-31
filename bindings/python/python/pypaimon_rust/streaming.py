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


def _acknowledge(scan, owner):
    if scan._pending is None:
        return
    pending_owner, checkpoint = scan._pending
    if pending_owner is None or pending_owner is owner:
        # Once the caller resumes, any iterator can retry a failed write.
        scan._pending = None, checkpoint
        scan.notify_checkpoint_complete(checkpoint)
    scan._pending = None


def _poll(scan, owner):
    _acknowledge(scan, owner)
    before = scan.checkpoint()
    plan = scan.plan()
    after = scan.checkpoint()
    if plan is not None:
        scan._pending = owner, after
    elif after is not None and after != before:
        # No plan was yielded, so this checkpoint is already safe to persist.
        scan._pending = None, after
        _acknowledge(scan, owner)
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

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

"""Lazy row iteration over a native reader."""


def rows(read, splits, parallelism, context):
    if read.limit == 0:
        return
    batches = read._row_batches(splits, parallelism)
    try:
        if context is not None:
            yield from context.rows(batches)
        else:
            from .data import iter_rows
            for batch in batches:
                yield from iter_rows(batch)
    except GeneratorExit:
        batches.close()
        raise
    except BaseException:
        # Keep the original read or row-conversion failure.
        try:
            batches.close()
        except BaseException:
            pass
        raise
    else:
        batches.close()

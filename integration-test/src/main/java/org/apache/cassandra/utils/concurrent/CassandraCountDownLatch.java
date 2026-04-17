/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.utils.concurrent;

import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;

import org.apache.cassandra.simulator.utils.Intercept;
import org.apache.cassandra.simulator.utils.NoSimulation;
import org.apache.cassandra.simulator.utils.Shared;
import org.apache.cassandra.simulator.utils.concurrent.Awaitable;

import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;

@Shared(scope = SIMULATION)
public interface CassandraCountDownLatch extends Awaitable
{
    @Intercept void decrement();
    @NoSimulation int count();

    @Intercept
    static CassandraCountDownLatch newCountDownLatch(int count)
    {
        return new Async(count);
    }

    class Async extends Awaitable.AsyncAwaitable implements CassandraCountDownLatch
    {
        private static final AtomicIntegerFieldUpdater<Async> countUpdater =
            AtomicIntegerFieldUpdater.newUpdater(Async.class, "count");
        private volatile int count;

        protected Async(int count)
        {
            this.count = count;
            if (count == 0) signal();
        }

        public void decrement()
        {
            if (countUpdater.decrementAndGet(this) == 0)
                signal();
        }

        public int count() { return count; }
    }
}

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

package org.apache.cassandra.simulator.systems;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.simulator.step.ObservableActions;
import org.apache.cassandra.simulator.utils.concurrent.Awaitable;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;

@PerClassLoader
public class InstrumentedCassandraCountDownLatch extends InterceptingAwaitable.InterceptingCondition implements CassandraCountDownLatch
{
    public static final String AWAIT = "cassandra.count_down_latch.await";
    public static final String DECREMENT = "cassandra.count_down_latch.decrement";

    private final AtomicInteger count;

    public InstrumentedCassandraCountDownLatch(int n)
    {
        this.count = new AtomicInteger(n);
        if (n == 0) signal();
    }

    public Awaitable await() throws InterruptedException
    {
        ObservableActions.emitCustom(AWAIT, null, Integer.toString(count.get()));
        return super.await();
    }

    public void decrement()
    {
        ObservableActions.emitCustom(DECREMENT, null, Integer.toString(count.get()));
        if (count.decrementAndGet() == 0)
            signal();
    }

    public int count()
    {
        return count.get();
    }
}

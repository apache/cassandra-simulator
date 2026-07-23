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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.simulator.step.ObservableAction;

@PerClassLoader
public class InterceptingCountDownLatch extends CountDownLatch
{
    private final InterceptingAwaitable.InterceptingCondition inner = new InterceptingAwaitable.InterceptingCondition();
    private final AtomicInteger count;

    public InterceptingCountDownLatch(int count)
    {
        super(Integer.MAX_VALUE); // parent AQS state is never used
        this.count = new AtomicInteger(count);
        if (count == 0) inner.signal();
    }

    @Override
    public void await() throws InterruptedException
    {
        InterceptorOfObservations.observeCurrent(ObservableAction.Kind.LATCH_AWAIT_CAPTURED, null, Integer.toString(count.get()));
        inner.await();
    }

    @Override
    public boolean await(long timeout, TimeUnit unit) throws InterruptedException
    {
        InterceptorOfObservations.observeCurrent(ObservableAction.Kind.LATCH_AWAIT_CAPTURED, null, Integer.toString(count.get()));
        inner.await();
        return true;
    }

    public void decrement()
    {
        InterceptorOfObservations.observeCurrent(ObservableAction.Kind.LATCH_COUNTDOWN_CAPTURED, null, Integer.toString(count.get()));
        if (count.decrementAndGet() == 0)
            inner.signal();
    }

    @Override
    public void countDown()
    {
        decrement();
    }

    @Override
    public long getCount()
    {
        return count.get();
    }

    public int count()
    {
        return (int) getCount();
    }

    @Override
    public String toString()
    {
        return getClass().getSimpleName() + "[count=" + count.get() + ']';
    }
}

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

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;

import org.apache.cassandra.simulator.utils.Intercept;
import org.apache.cassandra.simulator.utils.NoSimulation;
import org.apache.cassandra.simulator.utils.Shared;
import org.apache.cassandra.simulator.utils.concurrent.Awaitable;
import org.apache.cassandra.simulator.utils.concurrent.Condition;

import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;

@Shared(scope = SIMULATION, inner = Shared.Recursive.INTERFACES)
public interface WaitQueue
{
    public static interface Signal extends Condition
    {
        boolean isCancelled();
        boolean isSet();
        boolean checkAndClear();
        void cancel();
        Awaitable await() throws InterruptedException;
        boolean awaitUntil(long nanoTimeDeadline) throws InterruptedException;
    }

    @Intercept Signal register();
    @Intercept <V> Signal register(V supplyOnDone, Consumer<V> receiveOnDone);
    @Intercept boolean signal();
    @Intercept void signalAll();
    @NoSimulation boolean hasWaiters();
    @NoSimulation int getWaiting();

    @Intercept
    static WaitQueue newWaitQueue() { return new Standard(); }

    @Shared(scope = SIMULATION)
    class Standard implements WaitQueue
    {
        private final ConcurrentLinkedQueue<RegisteredSignal> queue = new ConcurrentLinkedQueue<>();

        private class RegisteredSignal extends Awaitable.AsyncAwaitable implements Signal
        {
            volatile boolean cancelled = false;
            volatile boolean signalled = false;

            public boolean isSignalled() { return signalled; }
            public void signal() { signalled = true; super.signal(); }
            public void signalAll() { signal(); }
            public boolean isCancelled() { return cancelled; }
            public boolean isSet() { return signalled || cancelled; }
            public boolean checkAndClear() { boolean set = isSet(); if (!set) cancelled = true; return set; }
            public void cancel() { cancelled = true; queue.remove(this); }
            public Awaitable await() throws InterruptedException { super.await(); return this; }
            public boolean awaitUntil(long nanoTimeDeadline) throws InterruptedException { return super.awaitUntil(nanoTimeDeadline); }
        }

        public Signal register()
        {
            RegisteredSignal s = new RegisteredSignal();
            queue.add(s);
            return s;
        }

        public <V> Signal register(V supplyOnDone, Consumer<V> receiveOnDone)
        {
            return register();
        }

        public boolean signal()
        {
            RegisteredSignal s = queue.poll();
            if (s != null) s.signal();
            return s != null;
        }

        public void signalAll()
        {
            RegisteredSignal s;
            while ((s = queue.poll()) != null) s.signal();
        }

        public boolean hasWaiters() { return !queue.isEmpty(); }
        public int getWaiting() { return queue.size(); }
    }
}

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

package org.apache.cassandra.simulator.utils.concurrent;

import java.util.concurrent.TimeUnit;

import org.apache.cassandra.simulator.utils.Intercept;
import org.apache.cassandra.simulator.utils.Shared;
import org.apache.cassandra.simulator.utils.UncheckedInterruptedException;

import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;
import static org.apache.cassandra.simulator.utils.Clock.Global.nanoTime;

@Shared(scope = SIMULATION)
public interface Awaitable
{
    boolean awaitUntil(long nanoTimeDeadline) throws InterruptedException;
    boolean awaitUntilThrowUncheckedOnInterrupt(long nanoTimeDeadline) throws UncheckedInterruptedException;
    boolean awaitUntilUninterruptibly(long nanoTimeDeadline);
    boolean await(long time, TimeUnit units) throws InterruptedException;
    boolean awaitThrowUncheckedOnInterrupt(long time, TimeUnit units) throws UncheckedInterruptedException;
    boolean awaitUninterruptibly(long time, TimeUnit units);
    Awaitable await() throws InterruptedException;
    Awaitable awaitThrowUncheckedOnInterrupt() throws UncheckedInterruptedException;
    Awaitable awaitUninterruptibly();

    abstract class AbstractAwaitable implements Awaitable
    {
        protected AbstractAwaitable() {}

        public boolean await(long time, TimeUnit unit) throws InterruptedException
        {
            return awaitUntil(nanoTime() + unit.toNanos(time));
        }

        public boolean awaitThrowUncheckedOnInterrupt(long time, TimeUnit units) throws UncheckedInterruptedException
        {
            try { return await(time, units); }
            catch (InterruptedException e) { throw new UncheckedInterruptedException(e); }
        }

        public boolean awaitUninterruptibly(long time, TimeUnit units)
        {
            return awaitUntilUninterruptibly(nanoTime() + units.toNanos(time));
        }

        public Awaitable awaitThrowUncheckedOnInterrupt() throws UncheckedInterruptedException
        {
            try { return await(); }
            catch (InterruptedException e) { throw new UncheckedInterruptedException(e); }
        }

        public boolean awaitUntilThrowUncheckedOnInterrupt(long nanoTimeDeadline) throws UncheckedInterruptedException
        {
            try { return awaitUntil(nanoTimeDeadline); }
            catch (InterruptedException e) { throw new UncheckedInterruptedException(e); }
        }

        public boolean awaitUntilUninterruptibly(long nanoTimeDeadline)
        {
            boolean interrupted = false;
            try
            {
                while (true)
                {
                    try { return awaitUntil(nanoTimeDeadline); }
                    catch (InterruptedException e) { interrupted = true; }
                }
            }
            finally { if (interrupted) Thread.currentThread().interrupt(); }
        }

        public Awaitable awaitUninterruptibly()
        {
            boolean interrupted = false;
            try
            {
                while (true)
                {
                    try { return await(); }
                    catch (InterruptedException e) { interrupted = true; }
                }
            }
            finally { if (interrupted) Thread.currentThread().interrupt(); }
        }
    }

    abstract class AsyncAwaitable extends AbstractAwaitable
    {
        private volatile boolean signaled = false;
        private final Object lock = new Object();

        protected synchronized void signal()
        {
            signaled = true;
            notifyAll();
        }

        public boolean awaitUntil(long nanoTimeDeadline) throws InterruptedException
        {
            if (signaled) return true;
            synchronized (lock)
            {
                while (!signaled)
                {
                    long remaining = nanoTimeDeadline - System.nanoTime();
                    if (remaining <= 0) return signaled;
                    lock.wait(TimeUnit.NANOSECONDS.toMillis(remaining) + 1);
                }
            }
            return true;
        }

        public Awaitable await() throws InterruptedException
        {
            awaitUntil(Long.MAX_VALUE);
            return this;
        }


        /**
         * A barebones {@link Awaitable} that uses mutual exclusion.
         * If your state will be updated while holding the object monitor, extend this class.
         */
        abstract class SyncAwaitable extends AbstractAwaitable
        {
            protected SyncAwaitable() {}

            /**
             * {@link Awaitable#await()}
             */
            public synchronized Awaitable await() throws InterruptedException
            {
                while (!isSignalled())
                    wait();
                return this;
            }

            /**
             * {@link Awaitable#awaitUntil(long)}
             */
            public synchronized boolean awaitUntil(long nanoTimeDeadline) throws InterruptedException
            {
                while (true)
                {
                    if (isSignalled()) return true;
                    if (!waitUntil(this, nanoTimeDeadline)) return false;
                }
            }

            /**
             * Return true once signalled. Unidirectional; once true, must never again be false.
             */
            protected abstract boolean isSignalled();

            @Intercept
            public boolean waitUntil(Object monitor, long deadlineNanos) throws InterruptedException
            {
                long wait = deadlineNanos - nanoTime();
                if (wait <= 0)
                    return false;

                monitor.wait((wait + 999999) / 1000000);
                return true;
            }
        }
    }
}

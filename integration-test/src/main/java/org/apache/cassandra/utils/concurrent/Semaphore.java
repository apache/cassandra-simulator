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

import java.util.concurrent.TimeUnit;

import org.apache.cassandra.simulator.utils.Intercept;
import org.apache.cassandra.simulator.utils.NoSimulation;
import org.apache.cassandra.simulator.utils.Shared;
import org.apache.cassandra.simulator.utils.UncheckedInterruptedException;

import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;

@Shared(scope = SIMULATION)
public interface Semaphore
{
    @NoSimulation int permits();
    @NoSimulation int drain();
    void release(int permits);
    @NoSimulation boolean tryAcquire(int acquire);
    @Intercept boolean tryAcquire(int acquire, long time, TimeUnit unit) throws InterruptedException;
    @Intercept boolean tryAcquireUntil(int acquire, long nanoTimeDeadline) throws InterruptedException;
    @Intercept void acquire(int acquire) throws InterruptedException;
    @Intercept void acquireThrowUncheckedOnInterrupt(int acquire) throws UncheckedInterruptedException;

    @Intercept
    static Semaphore newSemaphore(int permits) { return new Standard(permits, false); }

    @Intercept
    static Semaphore newFairSemaphore(int permits) { return new Standard(permits, true); }

    // nosemgrep: java.no-fqn -- JDK Semaphore conflicts with this interface
    class Standard extends java.util.concurrent.Semaphore implements Semaphore
    {
        private static final long serialVersionUID = 0L;

        public Standard(int permits) { this(permits, false); }
        public Standard(int permits, boolean fair) { super(permits, fair); }

        public int drain() { return drainPermits(); }
        public int permits() { return availablePermits(); }

        public boolean tryAcquireUntil(int acquire, long nanoTimeDeadline) throws InterruptedException
        {
            long wait = nanoTimeDeadline - System.nanoTime();
            return tryAcquire(acquire, Math.max(0, wait), TimeUnit.NANOSECONDS);
        }

        public void acquireThrowUncheckedOnInterrupt(int acquire) throws UncheckedInterruptedException
        {
            try { acquire(acquire); }
            catch (InterruptedException e) { throw new UncheckedInterruptedException(e); }
        }

        public void release(int permits) { super.release(permits); }
    }
}

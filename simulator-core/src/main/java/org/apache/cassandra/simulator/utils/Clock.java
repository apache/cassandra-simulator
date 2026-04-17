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

package org.apache.cassandra.simulator.utils;

import java.util.concurrent.TimeUnit;

@Shared(scope = Shared.Scope.SIMULATION)
public interface Clock
{
    public static class Global
    {
        private static Clock instance = new Default();

        public static long nanoTime() { return instance.nanoTime(); }
        public static long currentTimeMillis() { return instance.currentTimeMillis(); }
        public static long nowInSeconds() { return instance.nowInSeconds(); }
    }

    public static class Default implements Clock
    {
        public long nanoTime() { return System.nanoTime(); }
        public long currentTimeMillis() { return System.currentTimeMillis(); }
    }

    public long nanoTime();
    public long currentTimeMillis();

    public default long nowInSeconds() { return currentTimeMillis() / 1000L; }

    public static void waitUntil(long deadlineNanos) throws InterruptedException
    {
        long waitNanos = deadlineNanos - Clock.Global.nanoTime();
        if (waitNanos > 0)
            TimeUnit.NANOSECONDS.sleep(waitNanos);
    }
}

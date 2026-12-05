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

package org.apache.cassandra.simulator.test;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * An exception that escapes a simulated thread must reach Simulator.close() even if logging it parks
 * the thread for good. The uncaught exception handler logs the throwable on the simulated thread, and
 * formatting it runs instrumented code, so it has to record the throwable before it logs.
 */
public class UncaughtExceptionRecordedBeforeLoggingTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";
    private static final String MESSAGE = "thrown from a simulated thread";

    /**
     * Formatting this error parks the thread. Under interception the park deschedules the simulated
     * thread, and only the interrupt from Simulator.close() wakes it, so the thread cannot return from
     * the logging call before close().
     */
    static class ParkingWhenLoggedError extends Error
    {
        ParkingWhenLoggedError()
        {
            super(MESSAGE);
        }

        @Override
        public String getLocalizedMessage()
        {
            // close() stops simulated threads only by interrupting them, and once interceptWait() has
            // cleared the interceptor a further park would be a real JVM park that nothing wakes
            while (!Thread.interrupted())
                LockSupport.park();
            return super.getLocalizedMessage();
        }
    }

    private static Handler[] originalHandlers;

    /**
     * Replaces the root handlers with one that formats the thrown error, so logging reaches the park.
     * The real console handler would instead leave the parked thread holding its uninstrumented
     * monitor, which hangs the next simulation that logs.
     */
    @BeforeAll
    static void replaceRootHandlers()
    {
        Logger root = Logger.getLogger("");
        originalHandlers = root.getHandlers();
        for (Handler handler : originalHandlers)
            root.removeHandler(handler);
        root.addHandler(new Handler()
        {
            @Override
            public void publish(LogRecord record)
            {
                String.valueOf(record.getThrown());
            }

            @Override
            public void flush()
            {
            }

            @Override
            public void close()
            {
            }
        });
    }

    @AfterAll
    static void restoreRootHandlers()
    {
        Logger root = Logger.getLogger("");
        for (Handler handler : root.getHandlers())
            root.removeHandler(handler);
        for (Handler handler : originalHandlers)
            root.addHandler(handler);
    }

    private static int countParkedInGetLocalizedMessage()
    {
        int count = 0;
        for (Map.Entry<Thread, StackTraceElement[]> e : Thread.getAllStackTraces().entrySet())
        {
            if (!e.getKey().isAlive())
                continue;
            for (StackTraceElement frame : e.getValue())
            {
                if (frame.getClassName().endsWith("ParkingWhenLoggedError")
                    && frame.getMethodName().equals("getLocalizedMessage"))
                {
                    count++;
                    break;
                }
            }
        }
        return count;
    }

    @Test
    void uncaughtExceptionIsRecordedEvenIfLoggingItParks() throws InterruptedException
    {
        for (long seed = 0; seed <= 2; seed++)
        {
            Throwable thrown = null;
            try (Simulator sim = new Simulator(seed, PREFIX))
            {
                sim.simulate((SerializableRunnable) () -> {
                    throw new ParkingWhenLoggedError();
                });
            }
            catch (Throwable t)
            {
                thrown = t;
            }

            if (thrown == null)
                fail("seed=" + seed + ": Simulator.close() returned normally; the uncaught ParkingWhenLoggedError was lost (firstUncaught == null)");
            // the error comes from the simulation's isolated class loader, so compare by name
            assertEquals(ParkingWhenLoggedError.class.getName(), thrown.getClass().getName(), "seed=" + seed);
            assertEquals(MESSAGE, thrown.getMessage(), "seed=" + seed);
        }

        // the simulated threads must end once close() has interrupted them, or they keep their
        // simulation's isolated class loader reachable for the life of the JVM
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        int count = countParkedInGetLocalizedMessage();
        while (count != 0 && System.nanoTime() < deadline)
        {
            Thread.sleep(100);
            count = countParkedInGetLocalizedMessage();
        }
        assertEquals(0, count, "simulated threads still parked in ParkingWhenLoggedError.getLocalizedMessage after Simulator.close()");
    }
}

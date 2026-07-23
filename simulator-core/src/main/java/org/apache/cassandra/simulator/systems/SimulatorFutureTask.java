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

import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;

import org.apache.cassandra.simulator.utils.Closeable;
import org.apache.cassandra.simulator.utils.WithResources;

/**
 * Adapts simulator resource scopes to a standard FutureTask.
 */
class SimulatorFutureTask<T> extends FutureTask<T>
{
    SimulatorFutureTask(Callable<T> callable)
    {
        super(callable);
    }

    SimulatorFutureTask(WithResources withResources, Callable<T> callable)
    {
        super(() -> {
            try (Closeable close = withResources.get())
            {
                return callable.call();
            }
        });
    }
}

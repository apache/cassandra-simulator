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

import org.apache.cassandra.simulator.utils.Shared;
import org.apache.cassandra.simulator.utils.UncheckedInterruptedException;

import static org.apache.cassandra.simulator.utils.Shared.Recursive.INTERFACES;
import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;

@Shared(scope = SIMULATION, ancestors = INTERFACES, members = INTERFACES)
public interface Future<V> extends java.util.concurrent.Future<V>, Awaitable
{
    boolean isSuccess();
    Throwable cause();

    @Override
    default Future<V> await() throws InterruptedException { return this; }

    @Override
    default Future<V> awaitUninterruptibly() { return this; }

    @Override
    default Future<V> awaitThrowUncheckedOnInterrupt() throws UncheckedInterruptedException { return this; }

    @Override
    default boolean awaitUntil(long nanoTimeDeadline) throws InterruptedException { return true; }

    @Override
    default boolean awaitUntilUninterruptibly(long nanoTimeDeadline) { return true; }

    @Override
    default boolean awaitUntilThrowUncheckedOnInterrupt(long nanoTimeDeadline) throws UncheckedInterruptedException { return true; }

    @Override
    default boolean await(long time, TimeUnit units) throws InterruptedException { return true; }

    @Override
    default boolean awaitUninterruptibly(long time, TimeUnit units) { return true; }

    @Override
    default boolean awaitThrowUncheckedOnInterrupt(long time, TimeUnit units) throws UncheckedInterruptedException { return true; }
}

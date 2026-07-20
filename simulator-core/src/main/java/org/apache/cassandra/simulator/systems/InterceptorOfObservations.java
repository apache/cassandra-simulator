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

import javax.annotation.Nullable;

import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.utils.Shared;

import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;

/**
 * Receives observations produced in the dynamic scope of a simulated action.
 * Observations are different from consequences in that they have no material effect on the rest of the system.
 **/
@Shared(scope = SIMULATION)
public interface InterceptorOfObservations
{
    static void observeCurrent(ObservableAction.Kind kind, @Nullable Thread target, @Nullable String detail)
    {
        Thread thread = Thread.currentThread();
        if (thread instanceof InterceptibleThread)
            ((InterceptibleThread) thread).observe(kind, target, detail);
    }

    static void observeCurrentCustom(String name, @Nullable Thread target, @Nullable String detail)
    {
        Thread thread = Thread.currentThread();
        if (thread instanceof InterceptibleThread)
            ((InterceptibleThread) thread).observeCustom(name, target, detail);
    }

    default void observe(ObservableAction.Kind kind)
    {
        observe(kind, null, null);
    }

    void observe(ObservableAction.Kind kind, @Nullable Thread target, @Nullable String detail);

    void observeCustom(String name, @Nullable Thread target, @Nullable String detail);
}
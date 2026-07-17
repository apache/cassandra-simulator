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

package org.apache.cassandra.simulator.step;

import java.util.List;

import javax.annotation.Nullable;

/**
 * A runtime fact captured while debug capture is enabled on a {@link Session}.
 *
 * Capture records primitive interception separately from scheduler effects. For example,
 * UNPARK_CAPTURED records the call to unpark, while WAKEUP_FIRED records the later action
 * that resumes the target thread.
 */
public interface ObservableAction
{
    /** The runtime fact represented by an action. */
    enum Kind
    {
        THREAD_STARTED,
        THREAD_TERMINATED,
        PARK_CAPTURED,
        UNPARK_CAPTURED,
        THREAD_BLOCKED,
        THREAD_UNBLOCKED,
        WAKEUP_ENQUEUED,
        WAKEUP_FIRED,
        LATCH_AWAIT_CAPTURED,
        LATCH_COUNTDOWN_CAPTURED,
        WAIT_CAPTURED,
        NOTIFY_CAPTURED,
        SLEEP_CAPTURED,
        PRE_IO_CAPTURED,
        TIMEOUT_FIRED,
        CUSTOM
    }

    /** Sequence number within the session, starting at zero. */
    long sequence();

    /** Kind of runtime fact captured. */
    Kind kind();

    /** Stable, namespaced event name for {@link Kind#CUSTOM}; otherwise {@code null}. */
    @Nullable String name();

    /** Name of the thread that emitted the action. */
    String threadName();

    /** ID of the thread that emitted the action. */
    long threadId();

    /** ID of the affected thread, when it differs from the emitting thread. */
    @Nullable Long targetThreadId();

    /** Name of the affected thread, when it differs from the emitting thread. */
    @Nullable String targetThreadName();

    /** Stack trace of the emitting thread at the capture point. */
    List<StackTraceElement> stackTrace();

    /** Optional kind-specific data. */
    @Nullable String detail();
}

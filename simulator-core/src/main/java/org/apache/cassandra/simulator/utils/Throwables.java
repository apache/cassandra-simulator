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

import java.io.Closeable;
import java.util.function.Consumer;
import java.util.stream.Stream;

public class Throwables {
    public static RuntimeException unchecked(Throwable t) {
        if (t instanceof RuntimeException) return (RuntimeException) t;
        return new RuntimeException(t);
    }

    public static Throwable merge(Throwable existing, Throwable add)
    {
        if (existing == null) return add;
        if (add == null) return existing;
        existing.addSuppressed(add);
        return existing;
    }

    public static Throwable merge(Throwable t, Throwable add, boolean isFatal) { return merge(t, add); }

    public static void maybeFail(Throwable t) {
        if (t != null) throw unchecked(t);
    }

    public static void maybeFail(Throwable t, Class<? extends Throwable> type) { maybeFail(t); }

    public static <T> T orFail(Throwable t, T value) {
        if (t != null) throw unchecked(t);
        return value;
    }

    public static void perform(Runnable... actions) {
        for (Runnable a : actions) { try { a.run(); } catch (Throwable t) {} }
    }

    public static void perform(Stream<Runnable> actions) {
        actions.forEach(a -> { try { a.run(); } catch (Throwable t) {} });
    }

    public static Throwable close(Throwable existing, Closeable... closeables) { return existing; }

    public static void closeNonNull(Closeable... closeables) {}

    public static Throwable perform(Throwable existing, Runnable action) { return existing; }

    public static void performSuppressed(Consumer<Throwable> onThrowable, Runnable... actions) {}
}

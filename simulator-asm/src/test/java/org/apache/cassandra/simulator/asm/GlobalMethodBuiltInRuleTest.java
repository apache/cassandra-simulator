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

package org.apache.cassandra.simulator.asm;

import java.util.EnumSet;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.objectweb.asm.Opcodes;

import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.IDENTITY_HASH_CODE;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.PROBE;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.THREAD_START;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.TIME_UNIT_FALLBACK;
import static org.apache.cassandra.simulator.asm.Flag.DETERMINISTIC;
import static org.apache.cassandra.simulator.asm.Flag.GLOBAL_CLOCK;
import static org.apache.cassandra.simulator.asm.Flag.GLOBAL_METHODS;
import static org.apache.cassandra.simulator.asm.Flag.LOCK_SUPPORT;
import static org.apache.cassandra.simulator.asm.Flag.SYSTEM_CLOCK;
import static org.junit.jupiter.api.Assertions.assertEquals;

class GlobalMethodBuiltInRuleTest
{
    private static final String SYSTEM_METHODS = "org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global";
    private static final String GLOBAL_METHODS_CLASS = "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global";
    private static final String SIMULATED_TIME = "org/apache/cassandra/simulator/systems/SimulatedTime$Global";

    private static final BuiltInMethodRules RULES = BuiltInMethodRules.builder()
        .add(BuiltInMethodRules.Group.GLOBAL_METHODS,
             new InterceptRule.MethodCall("java/util/concurrent/TimeUnit", "sleep", "(J)V", SYSTEM_METHODS, "(Ljava/lang/Object;J)V"),
             new InterceptRule.StaticMethodCall("org/apache/cassandra/utils/Clock", "waitUntil", "(J)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("org/apache/cassandra/utils/concurrent/Awaitable$SyncAwaitable", "waitUntil", "(Ljava/lang/Object;J)Z", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("java/util/UUID", "randomUUID", "()Ljava/util/UUID;", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("com/google/common/util/concurrent/Uninterruptibles", "sleepUninterruptibly", "(JLjava/util/concurrent/TimeUnit;)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("sun/misc/Unsafe", "getUnsafe", "()Lsun/misc/Unsafe;", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("java/lang/Thread", "sleep", "(J)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("java/lang/Thread", "sleep", "(JI)V", SYSTEM_METHODS),
             new InterceptRule.MethodCall("java/util/concurrent/Future", "get", "()Ljava/lang/Object;", GLOBAL_METHODS_CLASS, "(Ljava/util/concurrent/Future;)Ljava/lang/Object;"),
             new InterceptRule.MethodCall("java/util/concurrent/Future", "get", "(JLjava/util/concurrent/TimeUnit;)Ljava/lang/Object;", GLOBAL_METHODS_CLASS, "(Ljava/util/concurrent/Future;JLjava/util/concurrent/TimeUnit;)Ljava/lang/Object;"))
        .add(IDENTITY_HASH_CODE,
             new InterceptRule.StaticMethodCall("java/lang/System", "identityHashCode", "(Ljava/lang/Object;)I", SYSTEM_METHODS))
        .add(TIME_UNIT_FALLBACK,
             new InterceptRule.MethodCall("java/util/concurrent/TimeUnit", "sleep", "(J)V", SYSTEM_METHODS, "(Ljava/lang/Object;J)V"))
        .add(PROBE,
             new InterceptRule.StaticMethodCall("java/util/concurrent/ThreadLocalRandom", "advanceProbe", "(I)I", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("java/util/concurrent/atomic/Striped64", "advanceProbe", "(I)I", SYSTEM_METHODS))
        .add(THREAD_START,
             new InterceptRule.MethodCall("java/lang/Thread", "start", "()V", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;)V"))
        .add(BuiltInMethodRules.Group.LOCK_SUPPORT,
             new InterceptRule.StaticMethodCall("java/util/concurrent/locks/LockSupport", "parkNanos", "(Ljava/lang/Object;J)V", SYSTEM_METHODS))
        .add(BuiltInMethodRules.Group.GLOBAL_CLOCK,
             new InterceptRule.StaticMethodCall("org/apache/cassandra/simulator/utils/TimeUtils", "timestampMicros", "()J", SIMULATED_TIME))
        .add(BuiltInMethodRules.Group.SYSTEM_CLOCK,
             new InterceptRule.StaticMethodCall("java/lang/System", "nanoTime", "()J", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("java/lang/System", "currentTimeMillis", "()J", SYSTEM_METHODS))
        .build();

    @Test
    void globalMethodRulesRedirectInstanceCalls()
    {
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKEVIRTUAL,
                       "java/util/concurrent/TimeUnit", "sleep", "(J)V",
                       SYSTEM_METHODS, "sleep", "(Ljava/lang/Object;J)V");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKEVIRTUAL,
                       "java/lang/Thread", "start", "()V",
                       GLOBAL_METHODS_CLASS, "start", "(Ljava/lang/Thread;)V");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKEINTERFACE,
                       "java/util/concurrent/Future", "get", "()Ljava/lang/Object;",
                       GLOBAL_METHODS_CLASS, "get", "(Ljava/util/concurrent/Future;)Ljava/lang/Object;");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKEINTERFACE,
                       "java/util/concurrent/Future", "get", "(JLjava/util/concurrent/TimeUnit;)Ljava/lang/Object;",
                       GLOBAL_METHODS_CLASS, "get", "(Ljava/util/concurrent/Future;JLjava/util/concurrent/TimeUnit;)Ljava/lang/Object;");
    }

    @Test
    void globalMethodRulesRedirectStaticCalls()
    {
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKESTATIC,
                       "org/apache/cassandra/utils/Clock", "waitUntil", "(J)V",
                       SYSTEM_METHODS, "waitUntil", "(J)V");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKESTATIC,
                       "org/apache/cassandra/utils/concurrent/Awaitable$SyncAwaitable", "waitUntil", "(Ljava/lang/Object;J)Z",
                       SYSTEM_METHODS, "waitUntil", "(Ljava/lang/Object;J)Z");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKESTATIC,
                       "java/lang/System", "identityHashCode", "(Ljava/lang/Object;)I",
                       SYSTEM_METHODS, "identityHashCode", "(Ljava/lang/Object;)I");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKESTATIC,
                       "java/util/UUID", "randomUUID", "()Ljava/util/UUID;",
                       SYSTEM_METHODS, "randomUUID", "()Ljava/util/UUID;");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKESTATIC,
                       "com/google/common/util/concurrent/Uninterruptibles", "sleepUninterruptibly", "(JLjava/util/concurrent/TimeUnit;)V",
                       SYSTEM_METHODS, "sleepUninterruptibly", "(JLjava/util/concurrent/TimeUnit;)V");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKESTATIC,
                       "sun/misc/Unsafe", "getUnsafe", "()Lsun/misc/Unsafe;",
                       SYSTEM_METHODS, "getUnsafe", "()Lsun/misc/Unsafe;");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKESTATIC,
                       "java/lang/Thread", "sleep", "(J)V",
                       SYSTEM_METHODS, "sleep", "(J)V");
        assertRedirect(EnumSet.of(GLOBAL_METHODS), Opcodes.INVOKESTATIC,
                       "java/lang/Thread", "sleep", "(JI)V",
                       SYSTEM_METHODS, "sleep", "(JI)V");
    }

    @Test
    void specializedFlagRulesRemainSeparate()
    {
        assertRedirect(EnumSet.of(DETERMINISTIC), Opcodes.INVOKEVIRTUAL,
                       "java/util/concurrent/TimeUnit", "sleep", "(J)V",
                       SYSTEM_METHODS, "sleep", "(Ljava/lang/Object;J)V");
        assertRedirect(EnumSet.of(DETERMINISTIC), Opcodes.INVOKESTATIC,
                       "java/util/concurrent/ThreadLocalRandom", "advanceProbe", "(I)I",
                       SYSTEM_METHODS, "advanceProbe", "(I)I");
        assertRedirect(EnumSet.of(DETERMINISTIC), Opcodes.INVOKESTATIC,
                       "java/util/concurrent/atomic/Striped64", "advanceProbe", "(I)I",
                       SYSTEM_METHODS, "advanceProbe", "(I)I");
        assertRedirect(EnumSet.of(LOCK_SUPPORT), Opcodes.INVOKESTATIC,
                       "java/util/concurrent/locks/LockSupport", "parkNanos", "(Ljava/lang/Object;J)V",
                       SYSTEM_METHODS, "parkNanos", "(Ljava/lang/Object;J)V");
        assertRedirect(EnumSet.of(GLOBAL_CLOCK), Opcodes.INVOKESTATIC,
                       "org/apache/cassandra/simulator/utils/TimeUtils", "timestampMicros", "()J",
                       "org/apache/cassandra/simulator/systems/SimulatedTime$Global", "timestampMicros", "()J");
        assertRedirect(EnumSet.of(SYSTEM_CLOCK), Opcodes.INVOKESTATIC,
                       "java/lang/System", "nanoTime", "()J",
                       SYSTEM_METHODS, "nanoTime", "()J");
        assertRedirect(EnumSet.of(SYSTEM_CLOCK), Opcodes.INVOKESTATIC,
                       "java/lang/System", "currentTimeMillis", "()J",
                       SYSTEM_METHODS, "currentTimeMillis", "()J");
    }

    @Test
    void deterministicModeDoesNotRedirectIdentityHashCode()
    {
        InterceptRuleTestSupport.RecordingVisitor output = transform(EnumSet.of(GLOBAL_METHODS, DETERMINISTIC));
        output.transformer.visitMethodInsn(Opcodes.INVOKESTATIC,
                                           "java/lang/System",
                                           "identityHashCode",
                                           "(Ljava/lang/Object;)I",
                                           false);

        assertEquals(List.of("method " + Opcodes.INVOKESTATIC
                             + " java/lang/System.identityHashCode(Ljava/lang/Object;)I false"),
                     output.events);
    }

    private static void assertRedirect(EnumSet<Flag> flags,
                                       int sourceOpcode,
                                       String sourceClass,
                                       String sourceMethod,
                                       String sourceDescriptor,
                                       String targetClass,
                                       String targetMethod,
                                       String targetDescriptor)
    {
        InterceptRuleTestSupport.RecordingVisitor output = transform(flags);
        output.transformer.visitMethodInsn(sourceOpcode, sourceClass, sourceMethod, sourceDescriptor,
                                           sourceOpcode == Opcodes.INVOKEINTERFACE);

        assertEquals(List.of("method " + Opcodes.INVOKESTATIC + ' '
                             + targetClass + '.' + targetMethod + targetDescriptor + " false"),
                     output.events);
    }

    private static InterceptRuleTestSupport.RecordingVisitor transform(EnumSet<Flag> flags)
    {
        InterceptRuleTestSupport.RecordingVisitor output = new InterceptRuleTestSupport.RecordingVisitor();
        ClassTransformer classTransformer = new ClassTransformer(Opcodes.ASM9,
                                                                 "example/Caller",
                                                                 flags,
                                                                 null);
        output.transformer = new GlobalMethodTransformer(flags,
                                                         classTransformer,
                                                         Opcodes.ASM9,
                                                         "call",
                                                         output,
                                                         RULES,
                                                         InterceptRules.none());
        return output;
    }
}

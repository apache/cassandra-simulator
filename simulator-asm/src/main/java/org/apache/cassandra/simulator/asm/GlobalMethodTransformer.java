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

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import static org.apache.cassandra.simulator.asm.Flag.GLOBAL_METHODS;
import static org.apache.cassandra.simulator.asm.TransformationKind.GLOBAL_METHOD;
import static org.apache.cassandra.simulator.asm.TransformationKind.THREAD_START;

/**
 * Redirects intercepted method calls and constructor instantiations at the bytecode level.
 *
 * <h3>Group A (hardcoded, always applied)</h3>
 * JVM-level primitives: {@code LockSupport.park/unpark}, {@code Thread.sleep},
 * {@code System.nanoTime/currentTimeMillis}, {@code UUID.randomUUID}, etc.
 * These are generic JVM concerns that every simulation must intercept.
 *
 * <h3>Group B (configurable via {@code customRules})</h3>
 * Application-specific factory methods and constructor redirects registered via
 * {@code Simulator.intercept()}. Includes both Cassandra custom-factory interfaces
 * (e.g. {@code WaitQueue.newWaitQueue()}) and JDK concrete-class substitutions
 * (e.g. {@code new CountDownLatch(n)} -> {@code new InterceptingCountDownLatch(n)}).
 */
class GlobalMethodTransformer extends MethodVisitor
{
    private final ClassTransformer transformer;
    private final String methodName;
    private final Set<InterceptRule> customRules;
    /** Enables the bulk of redirects: Thread.start, Executors, UUID, Unsafe, Uninterruptibles,
     *  TimeUnit.sleep, Future.get, @Intercept factory/constructor rules. */
    private boolean globalMethods;
    /** TimeUtils#timestampMicros -> SimulatedTime$Global.nextGlobalMonotonicMicros(). */
    private boolean globalClock;
    /** System#nanoTime() / System#currentTimeMillis() -> InterceptorOfSystemMethods$Global.<same>. */
    private boolean systemClock;
    /** LockSupport#park*(...) / LockSupport#unpark(Thread) -> InterceptorOfSystemMethods$Global.<same>. */
    private boolean lockSupport;
    /** Enables ThreadLocalRandom/Striped64 probe redirects (getProbe -> 0, advanceProbe, localInit elided);
     *  also suppresses System#identityHashCode redirect (identity hash must be stable for CHM). */
    private boolean deterministic;
    boolean hasSeenAnyMethodInsn;

    public GlobalMethodTransformer(EnumSet<Flag> flags, ClassTransformer transformer, int api, String methodName, MethodVisitor parent)
    {
        this(flags, transformer, api, methodName, parent, Collections.emptySet());
    }

    public GlobalMethodTransformer(EnumSet<Flag> flags, ClassTransformer transformer, int api, String methodName, MethodVisitor parent, Set<InterceptRule> customRules)
    {
        super(api, parent);
        this.globalMethods = flags.contains(GLOBAL_METHODS);
        this.globalClock = flags.contains(Flag.GLOBAL_CLOCK);
        this.systemClock = flags.contains(Flag.SYSTEM_CLOCK);
        this.lockSupport = flags.contains(Flag.LOCK_SUPPORT);
        this.deterministic = flags.contains(Flag.DETERMINISTIC);
        this.transformer = transformer;
        this.methodName = methodName;
        this.customRules = customRules;
    }

    @Override
    public void visitMethodInsn(int opcode, String owner, String name, String descriptor, boolean isInterface)
    {
        boolean isFirstMethodInsn = !hasSeenAnyMethodInsn;
        hasSeenAnyMethodInsn = true;

        // TimeUnit#sleep(long) [INVOKEVIRTUAL] -> InterceptorOfSystemMethods$Global.sleep(Object, long)
        if (globalMethods && ((opcode == Opcodes.INVOKEVIRTUAL && owner.equals("java/util/concurrent/TimeUnit") && name.equals("sleep"))))
        {
            transformer.witness(GLOBAL_METHOD);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global", name, "(Ljava/lang/Object;J)V", false);
        }
        // Clock#waitUntil(long)                                 -> InterceptorOfSystemMethods$Global.waitUntil(long)
        // Awaitable.SyncAwaitable#awaitUntil(long)              -> InterceptorOfSystemMethods$Global.awaitUntil(long)
        // System#identityHashCode(Object) (!deterministic)      -> InterceptorOfSystemMethods$Global.identityHashCode(Object)
        // UUID#randomUUID()                                     -> InterceptorOfSystemMethods$Global.randomUUID()
        // Uninterruptibles#sleepUninterruptibly(long, TimeUnit) -> InterceptorOfSystemMethods$Global.sleepUninterruptibly(long, TimeUnit)
        // Unsafe#getUnsafe()                                    -> InterceptorOfSystemMethods$Global.getUnsafe()
        else if (globalMethods && ((opcode == Opcodes.INVOKESTATIC && (
                owner.startsWith("org/apache/cassandra/utils/") && (
                        (owner.equals("org/apache/cassandra/utils/Clock") && name.equals("waitUntil"))
                                || (owner.equals("org/apache/cassandra/utils/concurrent/Awaitable$SyncAwaitable") && name.equals("awaitUntil")))
                        || !deterministic && owner.equals("java/lang/System") && name.equals("identityHashCode")
                        || owner.equals("java/util/UUID") && name.equals("randomUUID")
                        || owner.equals("com/google/common/util/concurrent/Uninterruptibles") && name.equals("sleepUninterruptibly")
                        || owner.equals("sun/misc/Unsafe") && name.equals("getUnsafe"))))
        )
        {
            transformer.witness(GLOBAL_METHOD);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global", name, descriptor, false);
        }
        // TimeUnit#sleep(long) [INVOKEVIRTUAL, ~globalMethods] -> InterceptorOfSystemMethods$Global.sleep(TimeUnit, long)
        else if (owner.equals("java/util/concurrent/TimeUnit") && name.equals("sleep"))
        {
            transformer.witness(GLOBAL_METHOD);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global", "sleep", "(Ljava/util/concurrent/TimeUnit;J)V", false);
        }
        // ThreadLocalRandom#getProbe(), Striped64#getProbe()     -> constant 0
        // ThreadLocalRandom#advanceProbe(int), Striped64#advanceProbe(int) -> InterceptorOfSystemMethods$Global.advanceProbe(int)
        // ThreadLocalRandom#localInit()                          -> elided (dropped)
        else if ((globalMethods || deterministic) && opcode == Opcodes.INVOKESTATIC &&
                 ((owner.equals("java/util/concurrent/ThreadLocalRandom") && (name.equals("getProbe") || name.equals("advanceProbe") || name.equals("localInit")))
                  || (owner.equals("java/util/concurrent/atomic/Striped64") && (name.equals("getProbe") || name.equals("advanceProbe"))))
        )
        {
            transformer.witness(GLOBAL_METHOD);
            // if we're in deterministic mode (i.e. for base ConcurrentHashMap) don't initialise ThreadLocalRandom
            if (name.equals("getProbe")) super.visitLdcInsn(0);
            else if (name.equals("advanceProbe")) super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global", name, descriptor, false);
        }
        // Thread#start() -> InterceptorOfGlobalMethods$Global.startThread(Thread)
        else if (globalMethods && opcode == Opcodes.INVOKEVIRTUAL && owner.equals("java/lang/Thread") && name.equals("start") && descriptor.equals("()V"))
        {
            transformer.witness(THREAD_START);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global", "startThread", "(Ljava/lang/Thread;)V", false);
        }
        // Thread#sleep(long), Thread#sleep(long, int) -> InterceptorOfSystemMethods$Global.sleep(long) / sleep(long, int)
        else if (globalMethods && opcode == Opcodes.INVOKESTATIC && owner.equals("java/lang/Thread") && name.equals("sleep"))
        {
            transformer.witness(GLOBAL_METHOD);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global", "sleep", descriptor, false);
        }
        // LockSupport#park(), #parkNanos(long), #parkNanos(Object, long), #parkUntil(long), #parkUntil(Object, long)
        // LockSupport#unpark(Thread)  ->  InterceptorOfSystemMethods$Global.<same name>(original descriptor)
        else if (lockSupport && opcode == Opcodes.INVOKESTATIC && owner.equals("java/util/concurrent/locks/LockSupport") && (name.startsWith("park") || name.equals("unpark")))
        {
            transformer.witness(TransformationKind.LOCK_SUPPORT);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global", name, descriptor, false);
        }
        // TimeUtils#timestampMicros() -> SimulatedTime$Global.nextGlobalMonotonicMicros()
        else if (globalClock && opcode == Opcodes.INVOKESTATIC && name.equals("timestampMicros") && owner.equals("org/apache/cassandra/simulator/utils/TimeUtils"))
        {
            transformer.witness(GLOBAL_METHOD);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/SimulatedTime$Global", "nextGlobalMonotonicMicros", descriptor, false);
        }
        // System#nanoTime(), System#currentTimeMillis() -> InterceptorOfSystemMethods$Global.<same name>()
        else if (systemClock && opcode == Opcodes.INVOKESTATIC && owner.equals("java/lang/System") && (name.equals("nanoTime") || name.equals("currentTimeMillis")))
        {
            transformer.witness(GLOBAL_METHOD);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global", name, descriptor, false);
        }
        // Future#get()                  -> InterceptorOfGlobalMethods$Global.futureGet(Future)
        // Future#get(long, TimeUnit)    -> InterceptorOfGlobalMethods$Global.futureGet(Future, long, TimeUnit)
        else if (globalMethods && opcode == Opcodes.INVOKEINTERFACE && owner.equals("java/util/concurrent/Future") && name.equals("get"))
        {
            transformer.witness(GLOBAL_METHOD);
            if (descriptor.equals("()Ljava/lang/Object;"))
                super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global", "futureGet", "(Ljava/util/concurrent/Future;)Ljava/lang/Object;", false);
            else if (descriptor.equals("(JLjava/util/concurrent/TimeUnit;)Ljava/lang/Object;"))
                super.visitMethodInsn(Opcodes.INVOKESTATIC, "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global", "futureGet", "(Ljava/util/concurrent/Future;JLjava/util/concurrent/TimeUnit;)Ljava/lang/Object;", false);
            else
                super.visitMethodInsn(opcode, owner, name, descriptor, isInterface);
        }
        else if (globalMethods && applyFactoryMethodRule(opcode, owner, name, descriptor, isInterface))
        {
            // handled by applyFactoryMethodRule
        }
        else if (globalMethods && applyConstructorInitRule(opcode, owner, name, descriptor, isFirstMethodInsn))
        {
            // handled by applyConstructorInitRule
        }
        else
        {
            super.visitMethodInsn(opcode, owner, name, descriptor, isInterface);
        }
    }

    /** Returns true and emits the redirect if a FactoryMethod rule matches this INVOKESTATIC. */
    private boolean applyFactoryMethodRule(int opcode, String owner, String name, String descriptor, boolean isInterface)
    {
        if (opcode != Opcodes.INVOKESTATIC)
            return false;
        for (InterceptRule rule : customRules)
        {
            if (rule instanceof InterceptRule.FactoryMethod)
            {
                InterceptRule.FactoryMethod fm = (InterceptRule.FactoryMethod) rule;
                if (owner.equals(fm.ownerInternal) && name.equals(fm.methodName))
                {
                    transformer.witness(GLOBAL_METHOD);
                    int closeParen = descriptor.indexOf(')');
                    String paramPart = descriptor.substring(1, closeParen); // e.g. "" or "I"
                    String returnDescriptor = descriptor.substring(closeParen + 1);
                    String key = fm.ownerInternal + '.' + name;

                    if (paramPart.isEmpty())
                    {
                        // Zero-arg factory: push key, call dispatchZeroArg(String)
                        super.visitLdcInsn(key);
                        super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                             "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global",
                                             "dispatchZeroArg", "(Ljava/lang/String;)Ljava/lang/Object;", false);
                    }
                    else if (paramPart.equals("I"))
                    {
                        // Int-arg factory: int is already on stack. Push key, SWAP, call dispatchIntArg(String, int).
                        super.visitLdcInsn(key);
                        super.visitInsn(Opcodes.SWAP);
                        super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                             "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global",
                                             "dispatchIntArg", "(Ljava/lang/String;I)Ljava/lang/Object;", false);
                    }
                    else if (paramPart.equals("Ljava/util/concurrent/ThreadFactory;"))
                    {
                        // Single-ThreadFactory variant: POP the factory (ignored - intercepting executor
                        // always creates InterceptibleThread internally), then dispatch as zero-arg.
                        super.visitInsn(Opcodes.POP);
                        super.visitLdcInsn(key);
                        super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                             "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global",
                                             "dispatchZeroArg", "(Ljava/lang/String;)Ljava/lang/Object;", false);
                    }
                    else if (paramPart.equals("ILjava/util/concurrent/ThreadFactory;"))
                    {
                        // Int + ThreadFactory variant: POP the factory (top of stack), then dispatch as int-arg.
                        super.visitInsn(Opcodes.POP);
                        super.visitLdcInsn(key);
                        super.visitInsn(Opcodes.SWAP);
                        super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                             "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global",
                                             "dispatchIntArg", "(Ljava/lang/String;I)Ljava/lang/Object;", false);
                    }
                    else
                    {
                        throw new UnsupportedOperationException("Unsupported factory descriptor: " + descriptor);
                    }
                    // CHECKCAST the result back to the original return type.
                    if (returnDescriptor.startsWith("L") && returnDescriptor.endsWith(";"))
                        super.visitTypeInsn(Opcodes.CHECKCAST, returnDescriptor.substring(1, returnDescriptor.length() - 1));
                    return true;
                }
            }
        }
        return false;
    }

    /** Returns true and emits the redirect if a Constructor rule matches this INVOKESPECIAL <init>. */
    private boolean applyConstructorInitRule(int opcode, String owner, String name, String descriptor, boolean isFirstMethodInsn)
    {
        if (opcode != Opcodes.INVOKESPECIAL || !name.equals("<init>"))
            return false;
        for (InterceptRule rule : customRules)
        {
            if (rule instanceof InterceptRule.Constructor)
            {
                InterceptRule.Constructor cr = (InterceptRule.Constructor) rule;
                if (owner.equals(cr.ownerInternal))
                {
                    // Don't redirect the super.<init> call inside the replacement class itself
                    if (transformer.className().equals(cr.implInternal) && methodName.equals("<init>") && isFirstMethodInsn)
                        return false;
                    transformer.witness(GLOBAL_METHOD);
                    super.visitMethodInsn(opcode, cr.implInternal, name, descriptor, false);
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public void visitTypeInsn(int opcode, String type)
    {
        if (globalMethods && opcode == Opcodes.NEW)
        {
            for (InterceptRule rule : customRules)
            {
                if (rule instanceof InterceptRule.Constructor)
                {
                    InterceptRule.Constructor cr = (InterceptRule.Constructor) rule;
                    if (type.equals(cr.ownerInternal))
                    {
                        super.visitTypeInsn(opcode, cr.implInternal);
                        return;
                    }
                }
            }
        }
        super.visitTypeInsn(opcode, type);
    }

    @Override
    public AnnotationVisitor visitAnnotation(String descriptor, boolean visible)
    {
        return Utils.checkForSimulationAnnotations(api, descriptor, super.visitAnnotation(descriptor, visible), (flag, add) -> {
            switch (flag)
            {
                default: throw new AssertionError();
                case GLOBAL_METHODS: globalMethods = add; break;
                case GLOBAL_CLOCK: globalClock = add; break;
                case SYSTEM_CLOCK: systemClock = add; break;
                case LOCK_SUPPORT: lockSupport = add; break;
                case DETERMINISTIC: deterministic = add; break;
                case MONITORS: throw new UnsupportedOperationException("Cannot currently toggle MONITORS at the method level");
            }
        });
    }
}

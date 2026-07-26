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

import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.GLOBAL_CLOCK;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.GLOBAL_METHODS;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.IDENTITY_HASH_CODE;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.LOCK_SUPPORT;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.PROBE;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.SYSTEM_CLOCK;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.TIME_UNIT_FALLBACK;
import static org.apache.cassandra.simulator.asm.TransformationKind.GLOBAL_METHOD;
import static org.apache.cassandra.simulator.asm.TransformationKind.THREAD_START;

/**
 * Redirects intercepted method calls and constructor instantiations at the bytecode level.
 *
 * <h3>Group A (built-in rules selected by transformation flags)</h3>
 * JVM-level primitives: {@code LockSupport.park/unpark}, {@code Thread.sleep},
 * {@code System.nanoTime/currentTimeMillis}, {@code UUID.randomUUID}, etc.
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
    private final BuiltInMethodRules builtInRules;
    private final InterceptRules customRules;
    /** Enables the bulk of built-in redirects: Thread.start, UUID, Unsafe,
     *  Uninterruptibles, TimeUnit.sleep, and Future.get. */
    private boolean globalMethods;
    /** TimeUtils#timestampMicros -> SimulatedTime$Global.timestampMicros(). */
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
        this(flags, transformer, api, methodName, parent, BuiltInMethodRules.none(), InterceptRules.none());
    }

    public GlobalMethodTransformer(EnumSet<Flag> flags, ClassTransformer transformer, int api, String methodName, MethodVisitor parent, InterceptRules customRules)
    {
        this(flags, transformer, api, methodName, parent, BuiltInMethodRules.none(), customRules);
    }

    public GlobalMethodTransformer(EnumSet<Flag> flags,
                                   ClassTransformer transformer,
                                   int api,
                                   String methodName,
                                   MethodVisitor parent,
                                   BuiltInMethodRules builtInRules,
                                   InterceptRules customRules)
    {
        super(api, parent);
        this.globalMethods = flags.contains(Flag.GLOBAL_METHODS);
        this.globalClock = flags.contains(Flag.GLOBAL_CLOCK);
        this.systemClock = flags.contains(Flag.SYSTEM_CLOCK);
        this.lockSupport = flags.contains(Flag.LOCK_SUPPORT);
        this.deterministic = flags.contains(Flag.DETERMINISTIC);
        this.transformer = transformer;
        this.methodName = methodName;
        this.builtInRules = builtInRules;
        this.customRules = customRules;
    }

    @Override
    public void visitMethodInsn(int opcode, String owner, String name, String descriptor, boolean isInterface)
    {
        boolean isFirstMethodInsn = !hasSeenAnyMethodInsn;
        hasSeenAnyMethodInsn = true;

        if (applyBuiltInMethodRule(opcode, owner, name, descriptor, isFirstMethodInsn)
            || applyMethodRule(customRules, opcode, owner, name, descriptor, isFirstMethodInsn, GLOBAL_METHOD))
            return;

        super.visitMethodInsn(opcode, owner, name, descriptor, isInterface);
    }

    private boolean applyBuiltInMethodRule(int opcode, String owner, String name, String descriptor, boolean isFirstMethodInsn)
    {
        if (globalMethods)
        {
            if (applyMethodRule(builtInRules.group(GLOBAL_METHODS), opcode, owner, name, descriptor, isFirstMethodInsn, GLOBAL_METHOD)
                || (!deterministic && applyMethodRule(builtInRules.group(IDENTITY_HASH_CODE), opcode, owner, name, descriptor, isFirstMethodInsn, GLOBAL_METHOD)))
                return true;
        }
        else if ((lockSupport || deterministic)
                 && applyMethodRule(builtInRules.group(TIME_UNIT_FALLBACK), opcode, owner, name, descriptor, isFirstMethodInsn, GLOBAL_METHOD))
        {
            return true;
        }

        if ((globalMethods || deterministic) && applyProbeRule(opcode, owner, name, descriptor))
            return true;

        if ((globalMethods || deterministic)
            && applyMethodRule(builtInRules.group(PROBE), opcode, owner, name, descriptor, isFirstMethodInsn, GLOBAL_METHOD))
            return true;

        if (globalMethods
            && applyMethodRule(builtInRules.group(BuiltInMethodRules.Group.THREAD_START), opcode, owner, name, descriptor, isFirstMethodInsn, THREAD_START))
            return true;

        if (lockSupport
            && applyMethodRule(builtInRules.group(LOCK_SUPPORT), opcode, owner, name, descriptor, isFirstMethodInsn, TransformationKind.LOCK_SUPPORT))
            return true;

        if (globalClock
            && applyMethodRule(builtInRules.group(GLOBAL_CLOCK), opcode, owner, name, descriptor, isFirstMethodInsn, GLOBAL_METHOD))
            return true;

        return systemClock
               && applyMethodRule(builtInRules.group(SYSTEM_CLOCK), opcode, owner, name, descriptor, isFirstMethodInsn, GLOBAL_METHOD);
    }

    private boolean applyProbeRule(int opcode, String owner, String name, String descriptor)
    {
        if (opcode != Opcodes.INVOKESTATIC)
            return false;

        boolean threadLocalRandom = owner.equals("java/util/concurrent/ThreadLocalRandom");
        boolean striped64 = owner.equals("java/util/concurrent/atomic/Striped64");
        if ((threadLocalRandom || striped64) && name.equals("getProbe") && descriptor.equals("()I"))
        {
            transformer.witness(GLOBAL_METHOD);
            super.visitLdcInsn(0);
            return true;
        }

        if (threadLocalRandom && name.equals("localInit") && descriptor.equals("()V"))
        {
            transformer.witness(GLOBAL_METHOD);
            return true;
        }
        return false;
    }

    /**
     * Finds and applies at most one rule, traversing the rule set once for this invocation.
     */
    private boolean applyMethodRule(InterceptRules rules,
                                    int opcode,
                                    String owner,
                                    String name,
                                    String descriptor,
                                    boolean isFirstMethodInsn,
                                    TransformationKind witness)
    {
        InterceptRules.RuleOrRules candidates = rules.forSourceOwner(owner);
        if (candidates == null)
            return false;

        for (int i = 0, size = candidates.size(); i < size; i++)
        {
            InterceptRule rule = candidates.get(i);
            if (!rule.match(opcode, owner, name, descriptor))
                continue;

            switch (rule.kind())
            {
                case FACTORY_METHOD:
                    transformer.witness(witness);
                    applyFactoryMethod((InterceptRule.FactoryMethod) rule, descriptor);
                    return true;

                case CONSTRUCTOR:
                    InterceptRule.Constructor constructor = (InterceptRule.Constructor) rule;
                    // Preserve the replacement class's own super/this constructor invocation.
                    if (transformer.className().equals(constructor.toClass)
                        && methodName.equals("<init>")
                        && isFirstMethodInsn)
                        return false;

                    transformer.witness(witness);
                    super.visitMethodInsn(opcode, constructor.toClass, name, descriptor, false);
                    return true;

                case METHOD_CALL:
                    InterceptRule.MethodCall methodCall = (InterceptRule.MethodCall) rule;
                    transformer.witness(witness);
                    // The original receiver is already beneath the arguments on the operand stack.
                    // The target descriptor consumes it as its first parameter.
                    super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                          methodCall.toClass,
                                          methodCall.fromMethod,
                                          methodCall.toMethodDescriptor,
                                          false);
                    return true;

                case STATIC_METHOD_CALL:
                    InterceptRule.StaticMethodCall staticMethodCall = (InterceptRule.StaticMethodCall) rule;
                    transformer.witness(witness);
                    super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                          staticMethodCall.destClass,
                                          staticMethodCall.sourceMethod,
                                          staticMethodCall.descriptor,
                                          false);
                    return true;

                default:
                    throw new AssertionError(rule.kind());
            }
        }
        return false;
    }

    private void applyFactoryMethod(InterceptRule.FactoryMethod factoryMethod, String descriptor)
    {
        int closeParen = descriptor.indexOf(')');
        String parameters = descriptor.substring(1, closeParen);
        String returnDescriptor = descriptor.substring(closeParen + 1);
        String key = factoryMethod.fromClass + '.' + factoryMethod.methodName;

        if (parameters.isEmpty())
        {
            super.visitLdcInsn(key);
            super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                  "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global",
                                  "dispatchZeroArg", "(Ljava/lang/String;)Ljava/lang/Object;", false);
        }
        else if (parameters.equals("I"))
        {
            super.visitLdcInsn(key);
            super.visitInsn(Opcodes.SWAP);
            super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                  "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global",
                                  "dispatchIntArg", "(Ljava/lang/String;I)Ljava/lang/Object;", false);
        }
        else if (parameters.equals("Ljava/util/concurrent/ThreadFactory;"))
        {
            super.visitInsn(Opcodes.POP);
            super.visitLdcInsn(key);
            super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                  "org/apache/cassandra/simulator/systems/InterceptorOfGlobalMethods$Global",
                                  "dispatchZeroArg", "(Ljava/lang/String;)Ljava/lang/Object;", false);
        }
        else if (parameters.equals("ILjava/util/concurrent/ThreadFactory;"))
        {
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

        if (returnDescriptor.startsWith("L") && returnDescriptor.endsWith(";"))
            super.visitTypeInsn(Opcodes.CHECKCAST, returnDescriptor.substring(1, returnDescriptor.length() - 1));
    }

    @Override
    public void visitTypeInsn(int opcode, String type)
    {
        InterceptRules.RuleOrRules candidates;
        if (opcode == Opcodes.NEW && (candidates = customRules.forSourceOwner(type)) != null)
        {
            for (int i = 0, size = candidates.size(); i < size; i++)
            {
                InterceptRule rule = candidates.get(i);
                if (!rule.match(opcode, type, null, null))
                    continue;

                if (rule.kind() != InterceptRule.Kind.CONSTRUCTOR)
                    throw new AssertionError(rule.kind());

                super.visitTypeInsn(opcode, ((InterceptRule.Constructor) rule).toClass);
                return;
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

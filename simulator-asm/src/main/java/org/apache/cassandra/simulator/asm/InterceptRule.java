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

import java.util.Objects;

import org.apache.cassandra.simulator.asm.InterceptRules.RuleOrRules;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

/**
 * A bytecode interception rule applied by {@link GlobalMethodTransformer}.
 */
public abstract class InterceptRule extends RuleOrRules
{
    public enum Kind
    {
        FACTORY_METHOD,
        CONSTRUCTOR,
        METHOD_CALL,
        STATIC_METHOD_CALL
    }

    private final Kind kind;
    public final String fromClass;

    private InterceptRule(Kind kind, String fromClass)
    {
        this.kind = kind;
        this.fromClass = fromClass;
    }

    public final Kind kind()
    {
        return kind;
    }

    public final String sourceOwner()
    {
        return fromClass;
    }

    @Override
    final int size()
    {
        return 1;
    }

    @Override
    final InterceptRule get(int index)
    {
        if (index != 0)
            throw new IndexOutOfBoundsException(index);
        return this;
    }

    /**
     * Tests an ASM instruction. For type instructions, {@code name} and {@code descriptor}
     * are {@code null} and {@code owner} contains the instruction's type.
     */
    public abstract boolean match(int opcode, String owner, String name, String descriptor);

    /**
     * Redirects a static factory invocation through
     * {@code InterceptorOfGlobalMethods.Global}'s factory dispatcher.
     */
    public static final class FactoryMethod extends InterceptRule
    {
        public final String methodName;
        public final String descriptor;

        public FactoryMethod(String fromClass, String methodName, String descriptor)
        {
            super(Kind.FACTORY_METHOD, fromClass);
            this.methodName = methodName;
            this.descriptor = descriptor;
        }

        public static FactoryMethod make(String fromClass, String methodName, String descriptor)
        {
            return new FactoryMethod(fromClass, methodName, descriptor);
        }

        @Override
        public boolean match(int opcode, String owner, String name, String descriptor)
        {
            return opcode == Opcodes.INVOKESTATIC
                   && fromClass.equals(owner)
                   && methodName.equals(name)
                   && this.descriptor.equals(descriptor);
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof FactoryMethod))
                return false;
            FactoryMethod that = (FactoryMethod) o;
            return fromClass.equals(that.fromClass)
                   && methodName.equals(that.methodName)
                   && descriptor.equals(that.descriptor);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(fromClass, methodName, descriptor);
        }

        @Override
        public String toString()
        {
            return "FactoryMethod(" + fromClass + '.' + methodName + descriptor + ')';
        }
    }

    /**
     * Redirects both allocation and constructor invocation from one concrete class to another.
     */
    public static final class Constructor extends InterceptRule
    {
        public final String toClass;

        public Constructor(String fromClass, String toClass)
        {
            super(Kind.CONSTRUCTOR, fromClass);
            this.toClass = toClass;
        }

        @Override
        public boolean match(int opcode, String owner, String name, String descriptor)
        {
            return fromClass.equals(owner)
                   && (opcode == Opcodes.NEW
                       || (opcode == Opcodes.INVOKESPECIAL && "<init>".equals(name)));
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof Constructor))
                return false;
            Constructor that = (Constructor) o;
            return fromClass.equals(that.fromClass);
        }

        @Override
        public int hashCode()
        {
            return fromClass.hashCode();
        }

        @Override
        public String toString()
        {
            return "Constructor(" + fromClass + " -> " + toClass + ')';
        }
    }

    /**
     * Redirects a static invocation to the same method on another class.
     *
     * Keeping the method name and descriptor fixed makes this a class substitution rather than
     * a general bytecode rewrite.
     */
    public static final class StaticMethodCall extends InterceptRule
    {
        public final String sourceMethod;
        public final String descriptor;
        public final String destClass;

        public StaticMethodCall(String sourceClass, String sourceMethod, String descriptor, String destClass)
        {
            super(Kind.STATIC_METHOD_CALL, sourceClass);
            this.sourceMethod = sourceMethod;
            this.descriptor = descriptor;
            this.destClass = destClass;
        }

        @Override
        public boolean match(int opcode, String owner, String name, String descriptor)
        {
            return opcode == Opcodes.INVOKESTATIC
                   && fromClass.equals(owner)
                   && sourceMethod.equals(name)
                   && this.descriptor.equals(descriptor);
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof StaticMethodCall))
                return false;
            StaticMethodCall that = (StaticMethodCall) o;
            return fromClass.equals(that.fromClass)
                   && sourceMethod.equals(that.sourceMethod)
                   && descriptor.equals(that.descriptor);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(fromClass, sourceMethod, descriptor);
        }

        @Override
        public String toString()
        {
            return "StaticMethodCall(" + fromClass + '.' + sourceMethod + descriptor
                   + " -> " + destClass + '.' + sourceMethod + descriptor + ')';
        }
    }

    /**
     * Redirects an instance invocation to a static method.
     *
     * The source receiver remains on the operand stack. Consequently, the target method's
     * first parameter must accept the source receiver, followed by the source method's original
     * parameters. The return types must be identical.
     */
    public static final class MethodCall extends InterceptRule
    {
        public final String fromMethod;
        public final String fromMethodDescriptor;
        public final String toClass;
        public final String toMethodDescriptor;

        public MethodCall(String fromClass,
                          String fromMethod,
                          String fromMethodDescriptor,
                          String toClass,
                          String toMethodDescriptor)
        {
            super(Kind.METHOD_CALL, fromClass);
            this.fromMethod = fromMethod;
            this.fromMethodDescriptor = fromMethodDescriptor;
            validateDescriptors(fromMethodDescriptor, toMethodDescriptor);
            this.toClass = toClass;
            this.toMethodDescriptor = toMethodDescriptor;
        }

        private static void validateDescriptors(String fromDescriptor, String toDescriptor)
        {
            Type[] fromArguments = Type.getArgumentTypes(fromDescriptor);
            Type[] toArguments = Type.getArgumentTypes(toDescriptor);
            if (toArguments.length != fromArguments.length + 1
                || (toArguments[0].getSort() != Type.OBJECT && toArguments[0].getSort() != Type.ARRAY)
                || !Type.getReturnType(fromDescriptor).equals(Type.getReturnType(toDescriptor)))
                throw new IllegalArgumentException("Target descriptor must prepend the source receiver: "
                                                   + fromDescriptor + " -> " + toDescriptor);

            for (int i = 0; i < fromArguments.length; i++)
            {
                if (!fromArguments[i].equals(toArguments[i + 1]))
                    throw new IllegalArgumentException("Target descriptor must prepend the source receiver: "
                                                       + fromDescriptor + " -> " + toDescriptor);
            }
        }

        @Override
        public boolean match(int opcode, String owner, String name, String descriptor)
        {
            return (opcode == Opcodes.INVOKEVIRTUAL
                    || opcode == Opcodes.INVOKEINTERFACE
                    || opcode == Opcodes.INVOKESPECIAL)
                   && fromClass.equals(owner)
                   && fromMethod.equals(name)
                   && fromMethodDescriptor.equals(descriptor);
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof MethodCall))
                return false;
            MethodCall that = (MethodCall) o;
            return fromClass.equals(that.fromClass)
                   && fromMethod.equals(that.fromMethod)
                   && fromMethodDescriptor.equals(that.fromMethodDescriptor);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(fromClass, fromMethod, fromMethodDescriptor);
        }

        @Override
        public String toString()
        {
            return "MethodCall(" + fromClass + '.' + fromMethod + fromMethodDescriptor
                   + " -> " + toClass + '.' + fromMethod + toMethodDescriptor + ')';
        }
    }
}

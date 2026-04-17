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

/**
 * A single ASM bytecode redirect rule, either for a static factory method or a constructor.
 *
 * Rules are registered via {@code Simulator.intercept()} and passed into {@link InterceptClasses}
 * before simulation starts. {@link GlobalMethodTransformer} applies them at class-load time.
 */
public abstract class InterceptRule
{
    private InterceptRule() {}

    /**
     * Redirects {@code INVOKESTATIC ownerInternal.methodName(descriptor)} to
     * {@code INVOKESTATIC InterceptorOfGlobalMethods$Global.methodName(descriptor)}.
     *
     * The descriptor and stack layout are unchanged; only the call target class changes.
     * A matching static method must exist in {@code InterceptorOfGlobalMethods.Global}.
     */
    public static final class FactoryMethod extends InterceptRule
    {
        public final String ownerInternal;
        public final String methodName;
        public final String descriptor;

        public FactoryMethod(String ownerInternal, String methodName, String descriptor)
        {
            this.ownerInternal = ownerInternal;
            this.methodName = methodName;
            this.descriptor = descriptor;
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof FactoryMethod)) return false;
            FactoryMethod that = (FactoryMethod) o;
            return ownerInternal.equals(that.ownerInternal) && methodName.equals(that.methodName);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(ownerInternal, methodName);
        }

        @Override
        public String toString()
        {
            return "FactoryMethod(" + ownerInternal + '.' + methodName + ')';
        }
    }

    /**
     * Redirects {@code NEW ownerInternal} and {@code INVOKESPECIAL ownerInternal.<init>} to
     * {@code NEW implInternal} and {@code INVOKESPECIAL implInternal.<init>} respectively.
     *
     * The {@code implInternal} class must have constructors compatible with {@code ownerInternal}.
     */
    public static final class Constructor extends InterceptRule
    {
        public final String ownerInternal;
        public final String implInternal;

        public Constructor(String ownerInternal, String implInternal)
        {
            this.ownerInternal = ownerInternal;
            this.implInternal = implInternal;
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof Constructor)) return false;
            Constructor that = (Constructor) o;
            return ownerInternal.equals(that.ownerInternal);
        }

        @Override
        public int hashCode()
        {
            return ownerInternal.hashCode();
        }

        @Override
        public String toString()
        {
            return "Constructor(" + ownerInternal + " -> " + implInternal + ')';
        }
    }
}

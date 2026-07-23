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

package org.apache.cassandra.simulator;

import java.lang.reflect.Method;

final class InterceptHelper
{
    private InterceptHelper()
    {
    }

    static String methodDescriptor(Method method)
    {
        StringBuilder descriptor = new StringBuilder("(");
        for (Class<?> parameter : method.getParameterTypes())
            descriptor.append(typeDescriptor(parameter));
        return descriptor.append(')')
                         .append(typeDescriptor(method.getReturnType()))
                         .toString();
    }

    private static String typeDescriptor(Class<?> type)
    {
        if (type == void.class)    return "V";
        if (type == boolean.class) return "Z";
        if (type == byte.class)    return "B";
        if (type == char.class)    return "C";
        if (type == short.class)   return "S";
        if (type == int.class)     return "I";
        if (type == long.class)    return "J";
        if (type == float.class)   return "F";
        if (type == double.class)  return "D";
        if (type.isArray())        return type.getName().replace('.', '/');
        return 'L' + type.getName().replace('.', '/') + ';';
    }
}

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

import java.util.AbstractQueue;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * A binary min-heap whose nodes remember their own position, so that a node can be removed in O(log n)
 * without searching for it.
 *
 * This is a port of Netty 4.1's DefaultPriorityQueue. The order in which nodes are sifted up and down, and
 * the way a removed node is replaced by the last node of the array, are kept exactly as they are there.
 * The simulator's comparators have no tie-break, so the relative order of nodes with equal keys is decided
 * by the shape of the heap alone. Any change to that shape changes the schedule a seed produces. Do not
 * "improve" the sifting logic.
 *
 * Nodes are compared by identity, never by equals.
 */
public final class IndexedHeap<T extends IndexedHeap.Node> extends AbstractQueue<T>
{
    /**
     * Implemented by anything stored in an IndexedHeap. The heap is passed to both methods so that a node
     * which sits in several heaps at once can keep a separate index for each of them.
     */
    public interface Node
    {
        /**
         * The index last set for the given heap, or NOT_IN_HEAP if the node is not in that heap.
         */
        int heapIndex(IndexedHeap<?> heap);

        /**
         * Called by the heap whenever the node moves. The index is NOT_IN_HEAP when the node leaves the heap.
         */
        void heapIndex(IndexedHeap<?> heap, int index);
    }

    public static final int NOT_IN_HEAP = -1;

    private static final Node[] EMPTY = new Node[0];

    private final Comparator<? super T> comparator;
    private T[] heap;
    private int size;

    @SuppressWarnings("unchecked")
    public IndexedHeap(Comparator<? super T> comparator, int initialCapacity)
    {
        if (comparator == null)
            throw new NullPointerException("comparator");
        this.comparator = comparator;
        this.heap = (T[]) (initialCapacity != 0 ? new Node[initialCapacity] : EMPTY);
    }

    @Override
    public int size()
    {
        return size;
    }

    @Override
    public boolean isEmpty()
    {
        return size == 0;
    }

    @Override
    public boolean contains(Object o)
    {
        return o instanceof Node && contains((Node) o, ((Node) o).heapIndex(this));
    }

    private boolean contains(Node node, int i)
    {
        return i >= 0 && i < size && node == heap[i];
    }

    /**
     * Removes every node, resetting the index of each one to NOT_IN_HEAP.
     */
    @Override
    public void clear()
    {
        for (int i = 0; i < size; ++i)
        {
            T node = heap[i];
            if (node != null)
            {
                node.heapIndex(this, NOT_IN_HEAP);
                heap[i] = null;
            }
        }
        size = 0;
    }

    @Override
    public boolean offer(T node)
    {
        if (node.heapIndex(this) != NOT_IN_HEAP)
            throw new IllegalArgumentException("already in this heap at index " + node.heapIndex(this) + ": " + node);

        // same growth policy as the JDK's priority queue: double while small, then grow by half
        if (size >= heap.length)
            heap = Arrays.copyOf(heap, heap.length + (heap.length < 64 ? heap.length + 2 : heap.length >>> 1));

        siftUp(size++, node);
        return true;
    }

    @Override
    public T poll()
    {
        if (size == 0)
            return null;

        T result = heap[0];
        result.heapIndex(this, NOT_IN_HEAP);

        T last = heap[--size];
        heap[size] = null;
        if (size != 0) // do not add the last node back if it was the only one
            siftDown(0, last);

        return result;
    }

    @Override
    public T peek()
    {
        return size == 0 ? null : heap[0];
    }

    /**
     * Removes the given node if it is in this heap, using the index the node holds for this heap.
     *
     * @return true if the node was in this heap
     */
    @Override
    @SuppressWarnings("unchecked")
    public boolean remove(Object o)
    {
        if (!(o instanceof Node))
            return false;

        Node node = (Node) o;
        int i = node.heapIndex(this);
        if (!contains(node, i))
            return false;

        node.heapIndex(this, NOT_IN_HEAP);
        if (--size == 0 || size == i)
        {
            // no nodes are left, or this was the last node of the array: nothing to repair
            heap[i] = null;
            return true;
        }

        // move the last node of the array into the hole; its index is set by the sift below
        T moved = heap[i] = heap[size];
        heap[size] = null;

        // contains() has established that node is the T we stored at index i
        if (comparator.compare((T) node, moved) < 0)
            siftDown(i, moved);
        else
            siftUp(i, moved);
        return true;
    }

    /**
     * Iterates in array order, which is not sorted order. Does not support removal.
     */
    @Override
    public Iterator<T> iterator()
    {
        return new Iterator<T>()
        {
            private int index;

            @Override
            public boolean hasNext()
            {
                return index < size;
            }

            @Override
            public T next()
            {
                if (index >= size)
                    throw new NoSuchElementException();
                return heap[index++];
            }
        };
    }

    private void siftDown(int k, T node)
    {
        int half = size >>> 1;
        while (k < half)
        {
            int iChild = (k << 1) + 1;
            T child = heap[iChild];

            // pick the smaller child; the left one wins a tie
            int iRight = iChild + 1;
            if (iRight < size && comparator.compare(child, heap[iRight]) > 0)
                child = heap[iChild = iRight];

            // stop as soon as node is less than or equal to the smaller child
            if (comparator.compare(node, child) <= 0)
                break;

            heap[k] = child;
            child.heapIndex(this, k);
            k = iChild;
        }

        heap[k] = node;
        node.heapIndex(this, k);
    }

    private void siftUp(int k, T node)
    {
        while (k > 0)
        {
            int iParent = (k - 1) >>> 1;
            T parent = heap[iParent];

            // stop as soon as node is greater than or equal to its parent
            if (comparator.compare(node, parent) >= 0)
                break;

            heap[k] = parent;
            parent.heapIndex(this, k);
            k = iParent;
        }

        heap[k] = node;
        node.heapIndex(this, k);
    }
}

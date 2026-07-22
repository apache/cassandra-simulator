package org.apache.cassandra.utils.concurrent;

import java.util.concurrent.atomic.AtomicInteger;

public final class CountDownLatch
{
    private final AtomicInteger count;

    private CountDownLatch(int count)
    {
        this.count = new AtomicInteger(count);
    }

    public static CountDownLatch newCountDownLatch(int count)
    {
        return new CountDownLatch(count);
    }

    public int count()
    {
        return count.get();
    }

    public void decrement()
    {
        while (true)
        {
            int cur = count.get();
            if (cur == 0 || count.compareAndSet(cur, cur - 1))
                return;
        }
    }
}

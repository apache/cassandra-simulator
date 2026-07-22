package org.apache.cassandra.utils;

import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

public final class TimeUUID implements Comparable<TimeUUID>
{
    private final long uuidTimestamp;
    private final long lsb;

    public TimeUUID(long uuidTimestamp, long lsb)
    {
        this.uuidTimestamp = uuidTimestamp;
        this.lsb = lsb;
    }

    public long uuidTimestamp()
    {
        return uuidTimestamp;
    }

    public long lsb()
    {
        return lsb;
    }

    @Override
    public int compareTo(TimeUUID that)
    {
        int c = Long.compare(this.uuidTimestamp, that.uuidTimestamp);
        return c != 0 ? c : Long.compare(this.lsb, that.lsb);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (!(o instanceof TimeUUID)) return false;
        TimeUUID that = (TimeUUID) o;
        return uuidTimestamp == that.uuidTimestamp && lsb == that.lsb;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(uuidTimestamp, lsb);
    }

    @Override
    public String toString()
    {
        return Long.toHexString(uuidTimestamp) + ':' + Long.toHexString(lsb);
    }

    public static final class Generator
    {
        private static final AtomicLong NEXT = new AtomicLong(System.nanoTime());

        public static TimeUUID nextTimeUUID()
        {
            return new TimeUUID(NEXT.incrementAndGet(), ThreadLocalRandom.current().nextLong());
        }
    }
}

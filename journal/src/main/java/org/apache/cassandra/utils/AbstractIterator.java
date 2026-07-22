package org.apache.cassandra.utils;

import java.util.Iterator;
import java.util.NoSuchElementException;

public abstract class AbstractIterator<T> implements Iterator<T>
{
    private enum State { READY, NOT_READY, DONE }
    private State state = State.NOT_READY;
    private T next;

    protected abstract T computeNext();

    protected final T endOfData()
    {
        state = State.DONE;
        return null;
    }

    @Override
    public boolean hasNext()
    {
        if (state == State.DONE)
            return false;
        if (state == State.READY)
            return true;
        next = computeNext();
        return state != State.DONE && (state = State.READY) == State.READY;
    }

    @Override
    public T next()
    {
        if (!hasNext())
            throw new NoSuchElementException();
        state = State.NOT_READY;
        return next;
    }
}

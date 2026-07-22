package org.apache.cassandra.utils;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

public final class MergeIterator<In, Out> implements Iterator<Out>
{
    public static abstract class Reducer<In, Out>
    {
        public abstract void reduce(int idx, In current);
        protected abstract Out getReduced();
        protected void onKeyChange() {}
    }

    private static final class Source<In>
    {
        final Iterator<In> iterator;
        In current;
        boolean hasCurrent;

        Source(Iterator<In> iterator)
        {
            this.iterator = iterator;
            advance();
        }

        void advance()
        {
            hasCurrent = iterator.hasNext();
            current = hasCurrent ? iterator.next() : null;
        }
    }

    private final List<Source<In>> sources;
    private final Comparator<? super In> comparator;
    private final Reducer<In, Out> reducer;
    private Out next;
    private boolean prepared;

    private MergeIterator(List<Iterator<In>> iterators, Comparator<? super In> comparator, Reducer<In, Out> reducer)
    {
        this.sources = new ArrayList<>(iterators.size());
        for (Iterator<In> iterator : iterators)
            this.sources.add(new Source<>(iterator));
        this.comparator = comparator;
        this.reducer = reducer;
    }

    public static <In, Out> MergeIterator<In, Out> get(List<Iterator<In>> iterators, Comparator<? super In> comparator, Reducer<In, Out> reducer)
    {
        return new MergeIterator<>(iterators, comparator, reducer);
    }

    public Out peek()
    {
        prepare();
        return next;
    }

    @Override
    public boolean hasNext()
    {
        prepare();
        return next != null;
    }

    @Override
    public Out next()
    {
        prepare();
        if (next == null)
            throw new NoSuchElementException();
        Out result = next;
        prepared = false;
        next = null;
        return result;
    }

    private void prepare()
    {
        if (prepared)
            return;
        prepared = true;
        next = computeNext();
    }

    private Out computeNext()
    {
        int first = -1;
        for (int i = 0; i < sources.size(); i++)
        {
            if (!sources.get(i).hasCurrent)
                continue;
            if (first < 0 || comparator.compare(sources.get(i).current, sources.get(first).current) < 0)
                first = i;
        }
        if (first < 0)
            return null;

        reducer.onKeyChange();
        In key = sources.get(first).current;
        for (int i = 0; i < sources.size(); i++)
        {
            Source<In> source = sources.get(i);
            if (!source.hasCurrent)
                continue;
            if (comparator.compare(source.current, key) == 0)
            {
                reducer.reduce(i, source.current);
                source.advance();
            }
        }
        return reducer.getReduced();
    }
}

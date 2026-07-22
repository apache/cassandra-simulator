package org.apache.cassandra.utils;

public final class Pair<L, R>
{
    public final L left;
    public final R right;

    private Pair(L left, R right)
    {
        this.left = left;
        this.right = right;
    }

    public static <L, R> Pair<L, R> create(L left, R right)
    {
        return new Pair<>(left, right);
    }
}

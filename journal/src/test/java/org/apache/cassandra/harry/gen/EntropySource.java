package org.apache.cassandra.harry.gen;

import java.util.Random;

public class EntropySource
{
    private final Random random;

    public EntropySource(long seed)
    {
        this.random = new Random(seed);
    }

    private EntropySource(Random random)
    {
        this.random = random;
    }

    public long next()
    {
        return random.nextLong();
    }

    public EntropySource derive()
    {
        return new EntropySource(new Random(random.nextLong()));
    }
}

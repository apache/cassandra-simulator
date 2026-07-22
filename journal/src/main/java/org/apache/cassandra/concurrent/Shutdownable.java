package org.apache.cassandra.concurrent;

import java.util.concurrent.TimeUnit;

public interface Shutdownable
{
    boolean isTerminated();
    Object shutdownNow();
    boolean awaitTermination(long timeout, TimeUnit units) throws InterruptedException;
}

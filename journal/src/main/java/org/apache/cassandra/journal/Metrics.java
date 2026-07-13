package org.apache.cassandra.journal;

final class Metrics<K, V>
{
    Metrics(String name) {}

    void register(Flusher flusher) {}

    void deregister() {}
}

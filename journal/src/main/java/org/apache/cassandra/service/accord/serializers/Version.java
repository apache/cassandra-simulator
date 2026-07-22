package org.apache.cassandra.service.accord.serializers;

public enum Version
{
    V1(1),
    LATEST(1);

    public final int version;

    Version(int version)
    {
        this.version = version;
    }
}

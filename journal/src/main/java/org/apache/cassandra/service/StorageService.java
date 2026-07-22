package org.apache.cassandra.service;

public final class StorageService
{
    public static final StorageService instance = new StorageService();

    public void stopTransports() {}

    private StorageService() {}
}

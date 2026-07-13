package accord.utils;

import java.util.function.Supplier;

/**
 * Minimal invariant helpers used by the journal code.
 */
public final class Invariants
{
    private Invariants()
    {
    }

    public static void require(boolean condition)
    {
        if (!condition)
            throw new IllegalStateException();
    }

    public static void require(boolean condition, String message, Object... args)
    {
        if (!condition)
            throw new IllegalStateException(String.format(message, args));
    }

    public static void require(boolean condition, Supplier<String> messageSupplier)
    {
        if (!condition)
            throw new IllegalStateException(messageSupplier.get());
    }

    public static void requireArgument(boolean condition)
    {
        if (!condition)
            throw new IllegalArgumentException();
    }
}

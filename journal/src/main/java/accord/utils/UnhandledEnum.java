package accord.utils;

public class UnhandledEnum extends RuntimeException
{
    public UnhandledEnum(Enum<?> value)
    {
        super(String.valueOf(value));
    }
}

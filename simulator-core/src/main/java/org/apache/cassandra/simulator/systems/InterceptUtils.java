package org.apache.cassandra.simulator.systems;

import java.util.function.Function;
import org.apache.cassandra.simulator.utils.UncheckedInterruptedException;

public class InterceptUtils
{
    /**
     * Pause, shared (currently) between IO and monoitor waits; we do an unbounded wait in both cases
     */
    public static void pause(InterceptibleThread thread, InterceptedWait.Kind kind, boolean disabled, Function<Thread, InterceptedWait.CaptureSites> captureWaitSite)
    {
        InterceptedWait.InterceptedConditionWait signal = new InterceptedWait.InterceptedConditionWait(kind, 0L, thread, captureWaitSite.apply(thread), null);
        thread.interceptWait(signal);

        // Save interrupt state to restore afterwards; new interrupts only arrive when terminating the simulation.
        boolean restoreInterrupt = Thread.interrupted();
        try
        {
            while (true)
            {
                try
                {
                    signal.awaitDeclaredUninterruptible();
                    return;
                }
                catch (InterruptedException e)
                {
                    if (disabled)
                        throw new UncheckedInterruptedException(e);
                    restoreInterrupt = true;
                }
            }
        }
        finally
        {
            if (restoreInterrupt)
                thread.interrupt();
        }
    }
}

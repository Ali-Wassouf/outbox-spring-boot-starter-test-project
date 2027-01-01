package space.aliwassouf.ledgerdemo.service.perf;

import space.aliwassouf.ledgerdemo.perf.instrumentation.Trace;

/** Holds the active {@link ChaosSettings}; each change is recorded as a FAULT trace line. */
public class ChaosControl {

    private volatile ChaosSettings settings = ChaosSettings.off();
    private volatile long slowdownUntilMillis = 0;

    public ChaosSettings settings() {
        return settings;
    }

    public void apply(ChaosSettings newSettings) {
        settings = newSettings;
        slowdownUntilMillis = newSettings.slowdownSeconds() > 0
                ? System.currentTimeMillis() + (long) (newSettings.slowdownSeconds() * 1000) : Long.MAX_VALUE;
        Trace.entry("FAULT").put("kind", "chaos").put("settings", newSettings.toString()).emit();
    }

    public double activeSlowdown() {
        ChaosSettings s = settings;
        return s.slowdownFactor() != 1 && System.currentTimeMillis() < slowdownUntilMillis ? s.slowdownFactor() : 1;
    }
}

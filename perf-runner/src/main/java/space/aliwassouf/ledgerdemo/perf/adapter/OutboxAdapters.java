package space.aliwassouf.ledgerdemo.perf.adapter;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/** The adapters perf-runner knows, by --adapter name. Adding a library: one entry here and its module. */
public final class OutboxAdapters {

    private static final Map<String, Supplier<OutboxAdapter>> ALL = new LinkedHashMap<>();

    static {
        ALL.put(AliwassoufStarterAdapter.NAME, AliwassoufStarterAdapter::new);
    }

    private OutboxAdapters() {
    }

    public static OutboxAdapter byName(String name) {
        Supplier<OutboxAdapter> adapter = ALL.get(name == null ? AliwassoufStarterAdapter.NAME : name);
        if (adapter == null) {
            throw new IllegalArgumentException("unknown --adapter " + name + "; known: " + String.join(", ", ALL.keySet()));
        }
        return adapter.get();
    }

    public static OutboxAdapter defaultAdapter() {
        return byName(AliwassoufStarterAdapter.NAME);
    }
}

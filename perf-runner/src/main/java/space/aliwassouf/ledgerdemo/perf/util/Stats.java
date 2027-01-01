package space.aliwassouf.ledgerdemo.perf.util;

import org.HdrHistogram.Histogram;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class Stats {

    private Stats() {
    }

    /** Microsecond histogram up to one hour. */
    public static Histogram histogram() {
        return new Histogram(3_600_000_000L, 3);
    }

    public static void record(Histogram h, long micros) {
        h.recordValue(Math.max(0, Math.min(micros, h.getHighestTrackableValue())));
    }

    /** Percentiles in milliseconds. */
    public static Map<String, Object> percentilesMs(Histogram h) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("count", h.getTotalCount());
        if (h.getTotalCount() == 0) {
            return m;
        }
        m.put("p50", h.getValueAtPercentile(50) / 1000.0);
        m.put("p90", h.getValueAtPercentile(90) / 1000.0);
        m.put("p99", h.getValueAtPercentile(99) / 1000.0);
        m.put("p999", h.getValueAtPercentile(99.9) / 1000.0);
        m.put("max", h.getMaxValue() / 1000.0);
        m.put("mean", h.getMean() / 1000.0);
        return m;
    }

    /** The HDR percentile curve, for the report's percentile chart. */
    public static List<double[]> curveMs(Histogram h) {
        List<double[]> points = new ArrayList<>();
        if (h.getTotalCount() == 0) {
            return points;
        }
        double[] ps = {0, 10, 25, 50, 75, 90, 95, 99, 99.5, 99.9, 99.95, 99.99, 100};
        for (double p : ps) {
            points.add(new double[]{p, h.getValueAtPercentile(p) / 1000.0});
        }
        return points;
    }

    public static double median(Collection<? extends Number> values) {
        List<Double> sorted = values.stream().map(Number::doubleValue).sorted().toList();
        if (sorted.isEmpty()) {
            return Double.NaN;
        }
        int n = sorted.size();
        return n % 2 == 1 ? sorted.get(n / 2) : (sorted.get(n / 2 - 1) + sorted.get(n / 2)) / 2;
    }

    public static double mean(Collection<? extends Number> values) {
        return values.stream().mapToDouble(Number::doubleValue).average().orElse(Double.NaN);
    }

    public static double cv(Collection<? extends Number> values) {
        double mean = mean(values);
        if (values.size() < 2 || mean == 0 || Double.isNaN(mean)) {
            return 0;
        }
        double var = values.stream().mapToDouble(v -> Math.pow(v.doubleValue() - mean, 2)).sum() / (values.size() - 1);
        return Math.sqrt(var) / Math.abs(mean);
    }

    public static double num(Object o) {
        return o instanceof Number n ? n.doubleValue() : Double.NaN;
    }

    public static double round(double v, int digits) {
        if (Double.isNaN(v) || Double.isInfinite(v)) {
            return v;
        }
        double f = Math.pow(10, digits);
        return Math.round(v * f) / f;
    }
}

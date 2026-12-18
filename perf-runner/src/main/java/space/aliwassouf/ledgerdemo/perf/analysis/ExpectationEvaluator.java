package space.aliwassouf.ledgerdemo.perf.analysis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Scores a scenario's numbers against expectations.yaml (section 7.2). Kinds:
 * <ul>
 *   <li>model: measured / formula must stay inside the tolerance band (both directions)</li>
 *   <li>absolute: "op expression", e.g. ">= 0.70" or "<= 2 * poll_interval_ms"</li>
 *   <li>relative: measured / the last accepted baseline's value, compared with the target</li>
 * </ul>
 * The actual value is the metric of the same name, or the one named by {@code metric:}. When the
 * machine was overloaded (8.3) performance verdicts become INFO; invariants are unaffected.
 */
public final class ExpectationEvaluator {

    private static final Pattern TARGET = Pattern.compile("^\\s*(<=|>=|==|<|>)\\s*(.+)$");

    private ExpectationEvaluator() {
    }

    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> evaluate(Map<String, Object> spec, Map<String, Object> values,
            Map<String, Object> baseline, boolean overloaded) {
        List<Map<String, Object>> results = new ArrayList<>();
        if (spec == null) {
            return results;
        }
        Function<String, Double> vars = name -> {
            Object v = values.get(name);
            if (v instanceof Number n) {
                return n.doubleValue();
            }
            throw new IllegalArgumentException("no value for '" + name + "'");
        };
        for (Map.Entry<String, Object> entry : spec.entrySet()) {
            if (entry.getKey().equals("invariants") || !(entry.getValue() instanceof Map)) {
                continue;
            }
            Map<String, Object> e = (Map<String, Object>) entry.getValue();
            String metric = String.valueOf(e.getOrDefault("metric", entry.getKey()));
            String kind = String.valueOf(e.getOrDefault("kind", "absolute"));
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", entry.getKey());
            r.put("kind", kind);
            r.put("why", e.get("why"));
            Double actual = values.get(metric) instanceof Number n ? n.doubleValue() : null;
            r.put("actual", actual);
            try {
                switch (kind) {
                    case "model" -> model(e, vars, actual, r);
                    case "relative" -> relative(e, metric, actual, baseline, r);
                    default -> absolute(e, vars, actual, r);
                }
            } catch (RuntimeException ex) {
                r.put("verdict", Verdict.INFO.name());
                r.put("note", "not evaluated: " + ex.getMessage());
            }
            boolean info = Boolean.TRUE.equals(e.get("info"));
            if ((info || overloaded) && !"INFO".equals(r.get("verdict"))) {
                r.put("verdictIfNotOverloaded", r.get("verdict"));
                r.put("verdict", Verdict.INFO.name());
                r.put("note", info ? "report-only expectation" : "machine above 85% CPU: performance verdicts downgraded to INFO");
            }
            results.add(r);
        }
        return results;
    }

    @SuppressWarnings("unchecked")
    private static void model(Map<String, Object> e, Function<String, Double> vars, Double actual, Map<String, Object> r) {
        String formula = String.valueOf(e.get("formula"));
        double predicted = Expr.eval(formula, vars);
        Map<String, Object> tol = (Map<String, Object>) e.getOrDefault("tolerance", Map.of("warn", 0.8, "fail", 0.6));
        double warn = ((Number) tol.get("warn")).doubleValue();
        double fail = ((Number) tol.get("fail")).doubleValue();
        r.put("formula", formula);
        r.put("filled", Expr.fill(formula, vars));
        r.put("expected", predicted);
        r.put("expectedText", "within " + warn + "x..." + Expr.format(1 / warn) + "x of " + Expr.format(predicted));
        requireActual(actual);
        double ratio = actual / predicted;
        r.put("ratio", ratio);
        double low = Math.min(ratio, 1 / ratio);
        r.put("verdict", (low >= warn ? Verdict.PASS : low >= fail ? Verdict.WARN : Verdict.FAIL).name());
    }

    private static void absolute(Map<String, Object> e, Function<String, Double> vars, Double actual, Map<String, Object> r) {
        String target = String.valueOf(e.get("target"));
        Matcher m = TARGET.matcher(target);
        if (!m.matches()) {
            throw new IllegalArgumentException("bad target " + target);
        }
        double bound = Expr.eval(m.group(2), vars);
        r.put("formula", target);
        r.put("filled", m.group(1) + " " + Expr.fill(m.group(2), vars));
        r.put("expected", bound);
        r.put("expectedText", m.group(1) + " " + Expr.format(bound));
        requireActual(actual);
        boolean ok = compare(actual, m.group(1), bound);
        Verdict verdict = ok ? Verdict.PASS : Verdict.FAIL;
        if (!ok && e.get("warnTarget") != null) {
            Matcher w = TARGET.matcher(String.valueOf(e.get("warnTarget")));
            if (w.matches() && compare(actual, w.group(1), Expr.eval(w.group(2), vars))) {
                verdict = Verdict.WARN;
            }
        }
        if (bound != 0) {
            r.put("ratio", actual / bound);
        }
        r.put("verdict", verdict.name());
    }

    @SuppressWarnings("unchecked")
    private static void relative(Map<String, Object> e, String metric, Double actual, Map<String, Object> baseline,
            Map<String, Object> r) {
        String target = String.valueOf(e.getOrDefault("target", "<= 1.15"));
        r.put("formula", "measured / baseline " + target);
        Object base = baseline == null ? null : ((Map<String, Object>) baseline.getOrDefault("values", Map.of())).get(metric);
        if (!(base instanceof Number b)) {
            r.put("verdict", Verdict.INFO.name());
            r.put("note", "no accepted baseline for this version line yet (perf.sh --accept-baseline)");
            return;
        }
        Matcher m = TARGET.matcher(target);
        if (!m.matches()) {
            throw new IllegalArgumentException("bad target " + target);
        }
        requireActual(actual);
        double ratio = actual / b.doubleValue();
        double bound = Double.parseDouble(m.group(2).trim());
        r.put("expected", b.doubleValue());
        r.put("expectedText", "baseline " + Expr.format(b.doubleValue()) + ", ratio " + target);
        r.put("ratio", ratio);
        r.put("verdict", (compare(ratio, m.group(1), bound) ? Verdict.PASS : Verdict.FAIL).name());
    }

    private static void requireActual(Double actual) {
        if (actual == null || Double.isNaN(actual)) {
            throw new IllegalArgumentException("no measured value");
        }
    }

    static boolean compare(double a, String op, double b) {
        return switch (op) {
            case "<=" -> a <= b + 1e-9;
            case ">=" -> a >= b - 1e-9;
            case "<" -> a < b;
            case ">" -> a > b;
            default -> Math.abs(a - b) < 1e-9;
        };
    }
}

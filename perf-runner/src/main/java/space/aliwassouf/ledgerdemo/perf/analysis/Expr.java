package space.aliwassouf.ledgerdemo.perf.analysis;

import java.util.Map;
import java.util.function.Function;

/**
 * Evaluates the arithmetic used in expectations.yaml: numbers, variables, + - * /, parentheses,
 * min(a, b), max(a, b). Also renders the formula with its values filled in, for the report.
 */
public final class Expr {

    private final String text;
    private final Function<String, Double> vars;
    private int pos;

    private Expr(String text, Function<String, Double> vars) {
        this.text = text;
        this.vars = vars;
    }

    public static double eval(String text, Map<String, ? extends Number> vars) {
        return eval(text, name -> {
            Number n = vars.get(name);
            if (n == null) {
                throw new IllegalArgumentException("unknown variable '" + name + "'");
            }
            return n.doubleValue();
        });
    }

    public static double eval(String text, Function<String, Double> vars) {
        Expr e = new Expr(text, vars);
        double v = e.sum();
        e.skip();
        if (e.pos != text.length()) {
            throw new IllegalArgumentException("unexpected '" + text.substring(e.pos) + "' in " + text);
        }
        return v;
    }

    /** The formula with each variable replaced by its value. */
    public static String fill(String text, Function<String, Double> vars) {
        StringBuilder out = new StringBuilder();
        int i = 0;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (Character.isLetter(c) || c == '_') {
                int j = i;
                while (j < text.length() && (Character.isLetterOrDigit(text.charAt(j)) || text.charAt(j) == '_')) {
                    j++;
                }
                String name = text.substring(i, j);
                if (name.equals("min") || name.equals("max")) {
                    out.append(name);
                } else {
                    try {
                        double v = vars.apply(name);
                        out.append(format(v));
                    } catch (RuntimeException e) {
                        out.append(name);
                    }
                }
                i = j;
            } else {
                out.append(c);
                i++;
            }
        }
        return out.toString();
    }

    static String format(double v) {
        if (Double.isNaN(v)) {
            return "NaN";
        }
        if (Math.abs(v) >= 100 || v == Math.rint(v)) {
            return String.valueOf(Math.round(v * 100) / 100.0).replaceAll("\\.0$", "");
        }
        return String.format("%.4g", v);
    }

    private double sum() {
        double v = product();
        while (true) {
            skip();
            if (peek('+')) {
                pos++;
                v += product();
            } else if (peek('-')) {
                pos++;
                v -= product();
            } else {
                return v;
            }
        }
    }

    private double product() {
        double v = unary();
        while (true) {
            skip();
            if (peek('*')) {
                pos++;
                v *= unary();
            } else if (peek('/')) {
                pos++;
                v /= unary();
            } else {
                return v;
            }
        }
    }

    private double unary() {
        skip();
        if (peek('-')) {
            pos++;
            return -unary();
        }
        return atom();
    }

    private double atom() {
        skip();
        if (peek('(')) {
            pos++;
            double v = sum();
            expect(')');
            return v;
        }
        int start = pos;
        if (pos < text.length() && (Character.isDigit(text.charAt(pos)) || text.charAt(pos) == '.')) {
            while (pos < text.length() && (Character.isDigit(text.charAt(pos)) || text.charAt(pos) == '.'
                    || text.charAt(pos) == 'e' || text.charAt(pos) == 'E')) {
                pos++;
            }
            return Double.parseDouble(text.substring(start, pos));
        }
        while (pos < text.length() && (Character.isLetterOrDigit(text.charAt(pos)) || text.charAt(pos) == '_')) {
            pos++;
        }
        String name = text.substring(start, pos);
        if (name.isEmpty()) {
            throw new IllegalArgumentException("expected a value at " + pos + " in " + text);
        }
        skip();
        if (peek('(')) {
            pos++;
            double a = sum();
            expect(',');
            double b = sum();
            expect(')');
            return switch (name) {
                case "min" -> Math.min(a, b);
                case "max" -> Math.max(a, b);
                default -> throw new IllegalArgumentException("unknown function " + name);
            };
        }
        return vars.apply(name);
    }

    private void expect(char c) {
        skip();
        if (!peek(c)) {
            throw new IllegalArgumentException("expected '" + c + "' at " + pos + " in " + text);
        }
        pos++;
    }

    private boolean peek(char c) {
        return pos < text.length() && text.charAt(pos) == c;
    }

    private void skip() {
        while (pos < text.length() && Character.isWhitespace(text.charAt(pos))) {
            pos++;
        }
    }
}

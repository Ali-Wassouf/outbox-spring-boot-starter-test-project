package space.aliwassouf.ledgerdemo.perf.load;

import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;

import java.util.List;
import java.util.UUID;
import java.util.random.RandomGenerator;

/** Picks the account(s) for each request: uniform(K), zipf(K, s), hot(1) or opposingPairs. */
public final class KeyDistribution {

    private final List<UUID> accounts;
    private final Scenario.Distribution spec;
    private final double[] zipfCdf;

    public KeyDistribution(List<UUID> accounts, Scenario.Distribution spec) {
        this.accounts = accounts;
        this.spec = spec;
        if ("zipf".equals(spec.type)) {
            zipfCdf = new double[accounts.size()];
            double sum = 0;
            for (int i = 0; i < accounts.size(); i++) {
                sum += 1.0 / Math.pow(i + 1, spec.s);
                zipfCdf[i] = sum;
            }
            for (int i = 0; i < zipfCdf.length; i++) {
                zipfCdf[i] /= sum;
            }
        } else {
            zipfCdf = null;
        }
    }

    /** The account a "hot" distribution favours (also reported by the S4 metrics). */
    public UUID hotAccount() {
        return accounts.get(0);
    }

    public UUID pick(RandomGenerator random) {
        return accounts.get(index(random));
    }

    /** Two different accounts. */
    public UUID[] pickTwo(RandomGenerator random) {
        int a = index(random);
        int b = index(random);
        while (b == a) {
            b = random.nextInt(accounts.size());
        }
        return new UUID[]{accounts.get(a), accounts.get(b)};
    }

    /** opposingPairs: a fixed pair, half the time in each order. */
    public UUID[] pickPair(RandomGenerator random) {
        int pairs = Math.max(1, Math.min(spec.pairs, accounts.size() / 2));
        int p = random.nextInt(pairs);
        UUID a = accounts.get(2 * p);
        UUID b = accounts.get(2 * p + 1);
        return random.nextBoolean() ? new UUID[]{a, b} : new UUID[]{b, a};
    }

    private int index(RandomGenerator random) {
        return switch (spec.type) {
            case "zipf" -> {
                double u = random.nextDouble();
                int lo = 0;
                int hi = zipfCdf.length - 1;
                while (lo < hi) {
                    int mid = (lo + hi) >>> 1;
                    if (zipfCdf[mid] < u) {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                yield lo;
            }
            case "hot" -> random.nextDouble() < spec.share ? 0 : 1 + random.nextInt(accounts.size() - 1);
            default -> random.nextInt(accounts.size());
        };
    }
}

package space.aliwassouf.ledgerdemo.perf.util;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Runs a command and captures its output. */
public final class Sh {

    public record Result(int code, String out, String err) {
        public boolean ok() {
            return code == 0;
        }

        public Result orThrow(List<String> command) {
            if (code != 0) {
                throw new IllegalStateException("Command failed (" + code + "): " + String.join(" ", command)
                        + "\n" + err + out);
            }
            return this;
        }
    }

    private Sh() {
    }

    public static Result run(File dir, Map<String, String> env, long timeoutSeconds, List<String> command) {
        try {
            ProcessBuilder builder = new ProcessBuilder(command).directory(dir);
            if (env != null) {
                builder.environment().putAll(env);
            }
            Process process = builder.start();
            CompletableFuture<String> out = CompletableFuture.supplyAsync(() -> read(process.getInputStream()));
            CompletableFuture<String> err = CompletableFuture.supplyAsync(() -> read(process.getErrorStream()));
            if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                return new Result(-1, out.getNow(""), "timeout after " + timeoutSeconds + "s");
            }
            return new Result(process.exitValue(), out.join(), err.join());
        } catch (IOException e) {
            return new Result(-1, "", e.toString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Result(-1, "", "interrupted");
        }
    }

    /** Runs with output passed through to the console (long builds). */
    public static int inherit(File dir, Map<String, String> env, List<String> command) {
        try {
            ProcessBuilder builder = new ProcessBuilder(command).directory(dir).inheritIO();
            if (env != null) {
                builder.environment().putAll(env);
            }
            return builder.start().waitFor();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return -1;
        }
    }

    private static String read(java.io.InputStream in) {
        try {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            return "";
        }
    }
}

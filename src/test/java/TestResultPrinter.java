import java.util.Optional;
import org.junit.jupiter.api.extension.BeforeTestExecutionCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;

/**
 * Prints one line per test (PASS / FAIL / SKIP plus the readable name) so that
 * `mvn test` output is easy to follow when showing it to someone.
 * Registered for every test through META-INF/services + junit-platform.properties.
 */
public class TestResultPrinter implements TestWatcher, BeforeTestExecutionCallback {

    private static final String START = "start";

    @Override
    public void beforeTestExecution(ExtensionContext ctx) {
        store(ctx).put(START, System.currentTimeMillis());
    }

    @Override
    public void testSuccessful(ExtensionContext ctx) {
        print("PASS", ctx, "");
    }

    @Override
    public void testFailed(ExtensionContext ctx, Throwable cause) {
        print("FAIL", ctx, "  <- " + cause.getMessage());
    }

    @Override
    public void testDisabled(ExtensionContext ctx, Optional<String> reason) {
        System.out.println("  [SKIP] " + ctx.getDisplayName());
        reason.ifPresent(r -> System.out.println("         " + r));
    }

    private void print(String status, ExtensionContext ctx, String extra) {
        Long start = store(ctx).get(START, Long.class);
        String time = start == null ? "" : " (" + (System.currentTimeMillis() - start) + " ms)";
        System.out.println("  [" + status + "] " + ctx.getDisplayName() + time + extra);
    }

    private ExtensionContext.Store store(ExtensionContext ctx) {
        return ctx.getStore(ExtensionContext.Namespace.create(getClass(), ctx.getUniqueId()));
    }
}

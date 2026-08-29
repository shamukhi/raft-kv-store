package raftkv;

/**
 * Minimal dependency-free test runner (no JUnit) so the project has zero
 * external dependencies end to end - consistent with the rest of the
 * codebase. Run with: java -cp bin raftkv.KVStateMachineTest
 * Exits with code 1 if any assertion fails, so it plugs into CI the same
 * way a real test runner would.
 */
public class KVStateMachineTest {

    static int failures = 0;

    public static void main(String[] args) {
        testSetAndGet();
        testDeleteRemovesKey();
        testGetMissingKeyReturnsNil();
        testUnknownCommandReturnsError();
        testOverwriteReplacesValue();

        if (failures > 0) {
            System.out.println(failures + " test(s) FAILED");
            System.exit(1);
        }
        System.out.println("All KVStateMachine tests PASSED");
    }

    static void testSetAndGet() {
        KVStateMachine kv = new KVStateMachine();
        kv.apply(new LogEntry(1, 1, "SET foo hello"));
        assertEqual("testSetAndGet", "hello", kv.get("foo"));
    }

    static void testDeleteRemovesKey() {
        KVStateMachine kv = new KVStateMachine();
        kv.apply(new LogEntry(1, 1, "SET foo hello"));
        kv.apply(new LogEntry(1, 2, "DELETE foo"));
        assertEqual("testDeleteRemovesKey", "(nil)", kv.get("foo"));
    }

    static void testGetMissingKeyReturnsNil() {
        KVStateMachine kv = new KVStateMachine();
        assertEqual("testGetMissingKeyReturnsNil", "(nil)", kv.get("never_set"));
    }

    static void testUnknownCommandReturnsError() {
        KVStateMachine kv = new KVStateMachine();
        String result = kv.apply(new LogEntry(1, 1, "FROBNICATE foo"));
        if (!result.startsWith("ERR")) {
            System.out.println("FAIL testUnknownCommandReturnsError: expected ERR prefix, got '" + result + "'");
            failures++;
        } else {
            System.out.println("PASS testUnknownCommandReturnsError");
        }
    }

    static void testOverwriteReplacesValue() {
        KVStateMachine kv = new KVStateMachine();
        kv.apply(new LogEntry(1, 1, "SET foo first"));
        kv.apply(new LogEntry(1, 2, "SET foo second"));
        assertEqual("testOverwriteReplacesValue", "second", kv.get("foo"));
    }

    static void assertEqual(String testName, String expected, String actual) {
        if (!expected.equals(actual)) {
            System.out.println("FAIL " + testName + ": expected '" + expected + "', got '" + actual + "'");
            failures++;
        } else {
            System.out.println("PASS " + testName);
        }
    }
}

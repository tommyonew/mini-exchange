package dev.miniexchange.proof.drill;

/** Ends the process at one crash point of section 6.3. */
public class CrashAspect {

    static final int EXIT_CODE = 137;

    public enum Point { K2 }

    /** The line that the aspect writes to the log before the crash starts with this. */
    static String sign(Point point) {
        return "Crash at " + point + ": ";
    }
}

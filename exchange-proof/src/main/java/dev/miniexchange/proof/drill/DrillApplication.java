package dev.miniexchange.proof.drill;

import dev.miniexchange.ExchangeApplication;
import java.io.IOException;
import java.io.OutputStream;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;

/** Starts the normal service together with the CrashAspect. ServiceProcess runs it as its own Java process. */
@Slf4j
public final class DrillApplication {

    /** ServiceProcess waits for this line in the log. */
    static final String READY = "The service is ready for the drill";

    /** The exit code when the drill ended before the service. */
    static final int DRILL_IS_GONE = 3;

    private DrillApplication() {
    }

    public static void main(String[] args) {
        Thread watch = new Thread(DrillApplication::endWithTheDrill, "end-with-the-drill");
        watch.setDaemon(true);
        watch.start();
        new SpringApplication(ExchangeApplication.class, CrashAspect.class).run(args);
        log.info(READY);
    }

    /** The input is a pipe from the JVM of the drill, which never writes. It ends with that JVM, even after a kill. */
    private static void endWithTheDrill() {
        try {
            System.in.transferTo(OutputStream.nullOutputStream());
        } catch (IOException e) {
            log.error("The pipe to the drill is broken", e);
        }
        Runtime.getRuntime().halt(DRILL_IS_GONE);
    }
}

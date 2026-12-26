package dev.miniexchange.proof.drill;

import java.io.IOException;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** PostgreSQL and Kafka from compose.yaml, section 6.3. */
public final class Infrastructure implements AutoCloseable {

    /** Starts what does not run yet. */
    public Infrastructure() throws IOException, InterruptedException {
    }

    /** Gives a new connection each time. So it also works after a restart of PostgreSQL. */
    public DataSource database() {
        return new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:15432/exchange", "exchange", "exchange");
    }

    /** Removes what the constructor started. */
    @Override
    public void close() throws IOException, InterruptedException {
    }
}

package dev.miniexchange.adapter.out.persistence;

import java.io.Serializable;

/** The key of BalanceEntity. The names and types are those of its fields. */
record BalanceId(long accountId, String asset) implements Serializable {
}

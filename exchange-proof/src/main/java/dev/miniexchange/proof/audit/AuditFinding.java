package dev.miniexchange.proof.audit;

/** One row that a query of the audit returned: the id of the query, for example I6, and what it found. */
public record AuditFinding(String queryId, String detail) {
}

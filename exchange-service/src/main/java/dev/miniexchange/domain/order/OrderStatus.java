package dev.miniexchange.domain.order;

/** The states of section 3.3. An order that is neither FILLED nor CANCELLED is live. */
public enum OrderStatus { ACCEPTED, OPEN, PARTIALLY_FILLED, FILLED, CANCELLED }

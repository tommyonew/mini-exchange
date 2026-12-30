package dev.miniexchange.domain.order;

/** An order that is neither FILLED nor CANCELLED is live. */
public enum OrderStatus { ACCEPTED, OPEN, PARTIALLY_FILLED, FILLED, CANCELLED }

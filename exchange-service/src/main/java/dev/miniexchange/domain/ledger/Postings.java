package dev.miniexchange.domain.ledger;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.ArrayList;
import java.util.List;

/** Builds the four kinds of posting. The lines of a kind always have the same order. */
public final class Postings {

    private static final long EXTERNAL = 0;
    private static final String CASH = "IDR";

    private Postings() {
    }

    public static Posting deposit(Deposit deposit) {
        return new Posting(PostingKind.DEPOSIT, "DEPOSIT:" + deposit.depositId(), List.of(
                new PostingLine(EXTERNAL, deposit.asset(), Bucket.AVAILABLE, -deposit.amount()),
                new PostingLine(deposit.accountId(), deposit.asset(), Bucket.AVAILABLE, deposit.amount())));
    }

    public static Posting hold(long orderId, OrderTerms terms) {
        String asset = heldAsset(terms);
        long amount = heldAmount(terms, terms.quantity());
        return new Posting(PostingKind.HOLD, "HOLD:" + orderId, List.of(
                new PostingLine(terms.accountId(), asset, Bucket.AVAILABLE, -amount),
                new PostingLine(terms.accountId(), asset, Bucket.HELD, amount)));
    }

    public static Posting release(long orderId, OrderTerms terms, long openQuantity) {
        String asset = heldAsset(terms);
        long amount = heldAmount(terms, openQuantity);
        return new Posting(PostingKind.RELEASE, "RELEASE:" + orderId, List.of(
                new PostingLine(terms.accountId(), asset, Bucket.HELD, -amount),
                new PostingLine(terms.accountId(), asset, Bucket.AVAILABLE, amount)));
    }

    public static Posting trade(Trade trade, OrderTerms buyer, OrderTerms seller) {
        long quantity = trade.quantity();
        long paid = Math.multiplyExact(trade.price(), quantity);
        long saved = Math.multiplyExact(Math.subtractExact(buyer.limitPrice(), trade.price()), quantity);
        List<PostingLine> lines = new ArrayList<>(List.of(
                new PostingLine(buyer.accountId(), CASH, Bucket.HELD, -heldAmount(buyer, quantity)),
                new PostingLine(seller.accountId(), CASH, Bucket.AVAILABLE, paid),
                new PostingLine(seller.accountId(), trade.symbol(), Bucket.HELD, -quantity),
                new PostingLine(buyer.accountId(), trade.symbol(), Bucket.AVAILABLE, quantity)));
        if (saved != 0) {
            lines.add(new PostingLine(buyer.accountId(), CASH, Bucket.AVAILABLE, saved));
        }
        String ref = "TRADE:" + trade.partitionId() + ":" + trade.seq() + ":" + trade.fillNo();
        return new Posting(PostingKind.TRADE, ref, lines);
    }

    private static String heldAsset(OrderTerms terms) {
        return terms.side() == Side.BUY ? CASH : terms.symbol();
    }

    private static long heldAmount(OrderTerms terms, long quantity) {
        return terms.side() == Side.BUY ? Math.multiplyExact(terms.limitPrice(), quantity) : quantity;
    }
}

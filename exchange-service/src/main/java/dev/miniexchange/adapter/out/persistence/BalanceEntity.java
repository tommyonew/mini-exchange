package dev.miniexchange.adapter.out.persistence;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "balance")
@IdClass(BalanceId.class)
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class BalanceEntity {

    @Id
    private long accountId;

    @Id
    private String asset;

    private long available;

    private long held;
}

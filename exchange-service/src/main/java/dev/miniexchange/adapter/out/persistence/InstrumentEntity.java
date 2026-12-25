package dev.miniexchange.adapter.out.persistence;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "instrument")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class InstrumentEntity {

    @Id
    private String symbol;

    private int partitionId;
}

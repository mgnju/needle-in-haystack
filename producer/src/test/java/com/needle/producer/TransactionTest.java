package com.needle.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class TransactionTest {

    private final String[] header = {"Time", "V1", "Amount", "Class"};

    @Test
    void leavesOutTimeAndClass() {
        Transaction tx = Transaction.fromCsv(header, "10.0,-1.5,25.0,1", 1);

        assertThat(tx.id()).isEqualTo("tx-000001");
        assertThat(tx.features()).containsOnlyKeys("V1", "Amount").containsEntry("V1", -1.5);
    }

    @Test
    void rejectsShortRows() {
        assertThatThrownBy(() -> Transaction.fromCsv(header, "10.0,-1.5", 2))
                .isInstanceOf(IllegalArgumentException.class);
    }
}

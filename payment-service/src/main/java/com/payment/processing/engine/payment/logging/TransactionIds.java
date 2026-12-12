package com.payment.processing.engine.payment.logging;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

/** Readable ids such as TXN-20261212-9F3A1C7B52D0. */
final class TransactionIds {

    private TransactionIds() {
    }

    static String next() {
        String date = LocalDate.now(ZoneOffset.UTC).format(DateTimeFormatter.BASIC_ISO_DATE);
        String random = UUID.randomUUID().toString().replace("-", "").substring(0, 12).toUpperCase();
        return "TXN-" + date + "-" + random;
    }
}

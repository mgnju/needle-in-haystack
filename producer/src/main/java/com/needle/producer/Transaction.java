package com.needle.producer;

import java.util.LinkedHashMap;
import java.util.Map;

/** One message on the transactions topic. */
public record Transaction(String id, Map<String, Double> features) {

    /** Builds a transaction from a CSV row, leaving out Time and the Class answer. */
    static Transaction fromCsv(String[] header, String line, long rowNumber) {
        String[] values = line.split(",");
        if (values.length != header.length) {
            throw new IllegalArgumentException("Row " + rowNumber + " has " + values.length
                    + " values, expected " + header.length);
        }
        Map<String, Double> features = new LinkedHashMap<>();
        for (int i = 0; i < header.length; i++) {
            if (!header[i].equals("Time") && !header[i].equals("Class")) {
                features.put(header[i], Double.parseDouble(values[i]));
            }
        }
        return new Transaction(String.format("tx-%06d", rowNumber), features);
    }
}

package com.needle.producer;

import java.io.BufferedReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

/** Reads the CSV and publishes each row as a transaction. */
@Component
public class ReplayRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(ReplayRunner.class);

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final Path csvPath;
    private final String topic;
    private final long limit;

    public ReplayRunner(KafkaTemplate<String, String> kafka, JsonMapper json,
            @Value("${replay.csv-path}") Path csvPath,
            @Value("${replay.topic}") String topic,
            @Value("${replay.limit}") long limit) {
        this.kafka = kafka;
        this.json = json;
        this.csvPath = csvPath;
        this.topic = topic;
        this.limit = limit;
    }

    @Override
    public void run(String... args) throws Exception {
        List<CompletableFuture<?>> sends = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(csvPath)) {
            String[] header = reader.readLine().replace("\"", "").split(",");
            String line;
            // A limit of 0 means send every row.
            while ((limit == 0 || sends.size() < limit) && (line = reader.readLine()) != null) {
                Transaction tx = Transaction.fromCsv(header, line, sends.size() + 1);
                sends.add(kafka.send(topic, tx.id(), json.writeValueAsString(tx)));
            }
        }
        kafka.flush();
        // Throws if any send failed, so the process exits with an error.
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();
        log.info("Sent {} transactions to {}", sends.size(), topic);
    }
}

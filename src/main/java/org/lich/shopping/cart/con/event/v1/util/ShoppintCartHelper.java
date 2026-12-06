package org.lich.shopping.cart.con.event.v1.util;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lich.shopping.cart.con.event.v1.consumer.RealTimeCartConsumer;
import org.lich.shopping.cart.con.event.v1.model.CartEvent;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public class ShoppintCartHelper {
    private static final Logger log =
            LogManager.getLogger(ShoppintCartHelper.class);
    private static String DT_FORMAT="dd-MM-yyyy HH:mm:ss.SSS z";
    private static String TIMEZONE_ID="Australia/Melbourne";
    private static final DateTimeFormatter LOCAL_DT_FORMAT = DateTimeFormatter.ofPattern(DT_FORMAT)
            .withZone(ZoneId.of(TIMEZONE_ID));
    public static void printMessageMetaData(ConsumerRecord<?, ?> record) {
        log.info("Received Kafka message");
        log.info("Topic     : {}", record.topic());
        log.info("Partition : {}", record.partition());
        log.info("Offset    : {}", record.offset());
        log.info("Timestamp : {} --> {}", record.timestamp(),
                LOCAL_DT_FORMAT.format(Instant.ofEpochMilli(record.timestamp())));
        log.info("Key       : {}", record.key());
        log.info("Message   : {}", record.value());
    }
}

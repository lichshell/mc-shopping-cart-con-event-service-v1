package org.lich.shopping.cart.con.event.v1.consumer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.lich.shopping.cart.con.event.v1.service.CartEventProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.lich.shopping.cart.con.event.v1.util.ShoppintCartHelper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * (a) Real-time / event-driven: every record is delivered on its own, as soon as the poll returns it, and its offset
 * is committed right after it was handled (AckMode.RECORD). A failure affects exactly that record.
 */
@Component
public class RealTimeCartConsumer {

    static final Channel JSON = new Channel(ConsumerPattern.REAL_TIME, SerdeType.JSON_SCHEMA);
    static final Channel STRING = new Channel(ConsumerPattern.REAL_TIME, SerdeType.STRING);

    private final CartEventProcessor processor;

    public RealTimeCartConsumer(CartEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(id = "realtime-json", topics = "${app.topics.realtime-json}",
            groupId = "${app.consumers.group-prefix}-realtime-json", containerFactory = "realTimeJsonFactory")
    public void onJson(ConsumerRecord<String, CartEvent> record) {
        ShoppintCartHelper.printMessageMetaData(record);
        processor.processRecord(record, JSON);
    }

    @KafkaListener(id = "realtime-string", topics = "${app.topics.realtime-string}",
            groupId = "${app.consumers.group-prefix}-realtime-string", containerFactory = "realTimeStringFactory")
    public void onString(ConsumerRecord<String, String> record) {
        ShoppintCartHelper.printMessageMetaData(record);
        processor.processRecord(record, STRING);
    }



}

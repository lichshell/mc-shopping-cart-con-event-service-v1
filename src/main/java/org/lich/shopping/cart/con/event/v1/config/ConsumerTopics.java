package org.lich.shopping.cart.con.event.v1.config;

import java.util.Map;
import java.util.Optional;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;
import org.springframework.stereotype.Component;

/** Maps a source topic name to its {@link Channel}; also knows the dead-letter naming rule. */
@Component
public class ConsumerTopics {

    public static final String DLT_SUFFIX = ".DLT";

    private final Map<String, Channel> byTopic;

    public ConsumerTopics(AppTopicsProperties t) {
        this.byTopic = Map.of(
                t.realtimeJson(), new Channel(ConsumerPattern.REAL_TIME, SerdeType.JSON_SCHEMA),
                t.realtimeString(), new Channel(ConsumerPattern.REAL_TIME, SerdeType.STRING),
                t.batchJson(), new Channel(ConsumerPattern.BATCH, SerdeType.JSON_SCHEMA),
                t.batchString(), new Channel(ConsumerPattern.BATCH, SerdeType.STRING),
                t.microBatchJson(), new Channel(ConsumerPattern.MICRO_BATCH, SerdeType.JSON_SCHEMA),
                t.microBatchString(), new Channel(ConsumerPattern.MICRO_BATCH, SerdeType.STRING));
    }

    public Optional<Channel> channelOf(String sourceTopic) {
        return Optional.ofNullable(byTopic.get(sourceTopic));
    }

    public static String dltOf(String sourceTopic) {
        return sourceTopic + DLT_SUFFIX;
    }
}

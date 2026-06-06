package com.mikkew.kafka.consumer;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MikkewConsumer {
	
	public static final Logger log = LoggerFactory.getLogger(MikkewConsumer.class);

	public static void main(String[] args) {
		Properties props = new Properties();
		props.setProperty("bootstrap.servers", "localhost:9092");
		props.setProperty("group.id", "mikkew-group");
		props.setProperty("enable.auto.commit", "true");
		props.setProperty("auto.commit.interval.ms", "1000");
		props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
		props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

		try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);) {
//			consumer.subscribe(Arrays.asList("mikkew-topic"));
			TopicPartition topicPartition = new TopicPartition("mikkew-topic", 1);
			consumer.assign(Arrays.asList(topicPartition));
			consumer.seek(topicPartition, 50);
			while (true) {
				ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
				for (ConsumerRecord<String, String> record : records)
					log.info("Offset = {}, Partition = {}, Key = {}, Value = {}", 
							record.offset(), record.partition(), record.key(), record.value());
			}
		}
	}
}

package com.mikkew.kafka.producers;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MikkewProducer {
	
	public static final Logger log = LoggerFactory.getLogger(MikkewProducer.class);

	public static void main(String[] args) {
		long startTime = System.currentTimeMillis();
		
		Properties props = new Properties();
		props.put("bootstrap.servers", "localhost:9092"); // Broker de kafka al que se va a conectar
		props.put("acks", "all");
		props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("linger.ms", "10");

		try (Producer<String, String> producer = new KafkaProducer<>(props);) {
			for (int i = 0; i < 100; i++) {
				producer.send(new ProducerRecord<>("mikkew-topic", String.valueOf(i), "mikkew-value"));
//				producer.send(new ProducerRecord<>("mikkew-topic", String.valueOf(i), "mikkew-value")).get();
//				producer.send(new ProducerRecord<>("mikkew-topic", (i % 2 == 0) ? "key-2.1" : "key-", String.valueOf(i)));
			}
			producer.flush();
//		} catch (InterruptedException | ExecutionException ex) {
//			log.error("Message producer interruped: ", ex);
		}
		
		log.info("Processing time = {} ms", (System.currentTimeMillis() - startTime));
	}

}

package com.mikkew.kafka.callbacks;

import java.util.Properties;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


class MikkewCallback implements Callback {
	
	private static final Logger log = LoggerFactory.getLogger(MikkewCallback.class);

	@Override
	public void onCompletion(RecordMetadata metadata, Exception exception) {
		if (exception != null) {
			log.info("There was an error {} ", exception.getMessage());
		}
		log.info("Offset = {}, Partition = {}, Topic = {}", 
				metadata.offset(), metadata.partition(), metadata.topic());
	}
	
}


public class MikkewCallbackProducer {
	
	private static final Logger log = LoggerFactory.getLogger(MikkewCallbackProducer.class);
	
	public static void main(String[] args) {
		long startTime = System.currentTimeMillis();

		Properties props = new Properties();
		props.put("bootstrap.servers", "localhost:9092"); // Broker de kafka al que se va a conectar
		props.put("acks", "all");
		props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("linger.ms", "10");

		try (Producer<String, String> producer = new KafkaProducer<>(props);) {
			for (int i = 0; i < 100000; i++) {
//				producer.send(new ProducerRecord<>("mikkew-topic", String.valueOf(i), "mikkew-value"), new Callback() {
//					
//					@Override
//					public void onCompletion(RecordMetadata metadata, Exception exception) {
//						if (exception != null) {
//							log.info("There was an error {} ", exception.getMessage());
//						}
//						log.info("Offset = {}, Partition = {}, Topic = {}", 
//								metadata.offset(), metadata.partition(), metadata.topic());
//					}
//				});
//				producer.send(new ProducerRecord<>("mikkew-topic", String.valueOf(i), "mikkew-value"), 
//						(metadata, exception) -> {
//							if (exception != null) {
//								log.info("There was an error {} ", exception.getMessage());
//							}
//							log.info("Offset = {}, Partition = {}, Topic = {}", 
//									metadata.offset(), metadata.partition(), metadata.topic());
//						});
				producer.send(new ProducerRecord<>("mikkew-topic", String.valueOf(i), "mikkew-value"), new MikkewCallback());
			}
			producer.flush();
		}

		log.info("Processing time = {} ms", (System.currentTimeMillis() - startTime));
	}
}

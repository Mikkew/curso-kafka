package com.mikkew.kafka.transactional;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TransactionalProducer {

	public static final Logger log = LoggerFactory.getLogger(TransactionalProducer.class);

	public static void main(String[] args) {
		long startTime = System.currentTimeMillis();

		Properties props = new Properties();
		props.put("bootstrap.servers", "localhost:9092"); // Broker de kafka al que se va a conectar
		props.put("acks", "all");
		props.put("transactional.id", "mikkew-producer-id");
		props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("linger.ms", "10");

		try (Producer<String, String> producer = new KafkaProducer<>(props);) {
			try {
				producer.initTransactions();
				producer.beginTransaction();
				for (int i = 0; i < 100000; i++) {
					producer.send(new ProducerRecord<>("mikkew-topic", String.valueOf(i), "mikkew-value"));
					if (i == 50000) {
						throw new Exception("Unexpected Exception");
					}
				}
				producer.commitTransaction();
				producer.flush();
			} catch (Exception ex) {
				log.error("Error ", ex);
				producer.abortTransaction();
			}
		}

		log.info("Processing time = {} ms", (System.currentTimeMillis() - startTime));
	}

}

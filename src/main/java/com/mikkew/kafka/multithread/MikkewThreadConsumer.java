package com.mikkew.kafka.multithread;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MikkewThreadConsumer extends Thread {
	
	private final KafkaConsumer<String, String> consumer;
	
	private final AtomicBoolean closed = new AtomicBoolean(false);
	
	private static final Logger log = LoggerFactory.getLogger(MikkewThreadConsumer.class);

	public MikkewThreadConsumer(KafkaConsumer<String, String> consumer) {
		this.consumer = consumer;
	}

	@Override
	public void run() {
		consumer.subscribe(Arrays.asList("mikkew-topic"));
		
			try {
				while(!closed.get()) {
					ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
					for (ConsumerRecord<String, String> record : records) {
						log.debug("Offset = {}, Partition = {}, Key = {}, Value = {}", 
								record.offset(), record.partition(), record.key(), record.value());
						if ((Integer.parseInt(record.key()) % 100000) == 0 ) {
							log.info("Offset = {}, Partition = {}, Key = {}, Value = {}", 
									record.offset(), record.partition(), record.key(), record.value());
						}
					}
						
				}
			} catch (WakeupException ex) {
				if (!closed.get()) {
					throw ex;
				}
			} finally {
				consumer.close();
			}
		}
	

	public void shutdown() {
		closed.set(true);
		consumer.wakeup();
	}
}

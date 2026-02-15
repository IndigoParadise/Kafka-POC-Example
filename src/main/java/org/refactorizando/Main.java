package org.refactorizando;


import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.refactorizando.configuration.KafkaPOCProperties;
import org.refactorizando.domain.dto.AppOrder;
import org.refactorizando.infrastructure.MyKafkaBoostrap;

import java.time.Duration;
import java.util.List;

//TIP To <b>Run</b> code, press <shortcut actionId="Run"/> or
// click the <icon src="AllIcons.Actions.Execute"/> icon in the gutter.
public class Main {
    static void main() throws Exception {

        ObjectMapper objectMapper = new ObjectMapper();
        MyKafkaBoostrap.boostrap();
        try(var producer = new KafkaProducer<String,String>(KafkaPOCProperties.getProperties())) {
            for (int i = 0; i < 100; i++) {
                AppOrder order = new AppOrder(i, new java.util.Date(), "Item" + i);
                String payload = objectMapper.writeValueAsString(order);
                System.out.println("Sending order: " + order);
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(KafkaPOCProperties.getProperties().getProperty("kafka.topic-name"), payload);
                producer.send(record);
            }
        }
        try(var consumer = new KafkaConsumer<String,String>(KafkaPOCProperties.getProperties())) {
            consumer.subscribe(List.of(KafkaPOCProperties.getProperties().getProperty("kafka.topic-name")));
            for(int i = 0; i < 100; i++) {
                ConsumerRecords<String,String> records = consumer.poll(Duration.ofMillis(1000L));
                System.out.println("Received " + records.count() + " records");
                for (ConsumerRecord<String,String> record : records) {
                    System.out.println("Received order: " + record.value());
                }
            }
        }
        System.out.println("Finished.");

    }




}

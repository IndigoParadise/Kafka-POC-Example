package org.refactorizando.configuration;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.InputStream;
import java.util.Properties;

public class KafkaPOCProperties {
    private static  Properties properties;

    private KafkaPOCProperties(){}

    public static Properties getProperties(){
        if(properties == null){
            properties = new Properties();
            try (InputStream input =
                         KafkaPOCProperties.class.getClassLoader()
                                 .getResourceAsStream("application.properties")) {

                if (input == null) {
                    throw new RuntimeException("application.properties not found");
                }

                properties.load(input);

            } catch (Exception e) {
                throw new RuntimeException("Failed to load application.properties", e);
            }
            properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                    StringSerializer.class.getName());

            properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                    StringSerializer.class.getName());
        }

        return properties ;
    }




}

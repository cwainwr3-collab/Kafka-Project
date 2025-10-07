package kafka.project;

import java.util.Arrays;
import java.util.Properties;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.time.Duration;

//This is the kafka inventory consumer, it parses the game which has been ordered from order data and uses a producer to send it to the inventory topic
//This, the inventory stock consumer, and restock consumer demonstrate how kafka can handle a chain of events which would help save data if any one consumer were to go down
public class KafkaInventoryConsumer 
{
    private static final Logger logger = LoggerFactory.getLogger(KafkaInventoryConsumer.class);

    public static void main(String[] args) 
    {
        //Configure Kafka Consumer properties
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092"); // Replace with your Kafka broker address
        props.put("group.id", "order2-consumer-group"); // Replace with a unique group ID
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        //Create Kafka Consumer
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        //Subscribe to topic
        String topic = "orders"; 
        consumer.subscribe(Arrays.asList(topic));

        //Poll for messages
        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100)); // Poll for 100ms
            if (records.isEmpty()) {
                continue;
            }
            for (ConsumerRecord<String, String> record : records) 
            {
                //Process each message 
                String data = record.value();
                
                //debug message to see that consumer retrieved data
                System.out.println("Inventory consumer received message: " + data);
                
                //creating variables to seperate data
                String game = "";

                //Seperating to determine what stock changed
                for(int i = 0; i < data.length(); i++)
                {
                    if(data.charAt(i) == ',')
                    {
                        game = data.substring(i+1, data.length());
                        break;
                    }
                }

                //send the game to the inventory topic using a producer?
                //creating our producer and properties
                Properties proProps = new Properties();
                proProps.put("bootstrap.servers", "localhost:9092");
                proProps.put("linger.ms", 1);
                proProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
                proProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

                Producer<String, String> producer = new KafkaProducer<>(proProps);
                producer.send(new ProducerRecord<String, String>("inventory", game));

            }
        }
    }
}
package kafka.project;

import java.util.Arrays;
import java.util.Properties;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.time.Duration;

//This is our restock consumer, it retrieves data from the restock topic and uses it to edit our database by adding 10 more stock to the given game
public class KafkaRestockConsumer
{
    private static final Logger logger = LoggerFactory.getLogger(KafkaInventoryStockConsumer.class);

    public static void main(String[] args) 
    {
        //Configure Kafka Consumer properties
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092"); // Replace with your Kafka broker address
        props.put("group.id", "restock-consumer-group"); // Replace with a unique group ID
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        //Create Kafka Consumer
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        //Subscribe to topic
        String topic = "restock"; 

        consumer.subscribe(Arrays.asList(topic));
         //Poll for messages
         while (true) 
         {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100)); // Poll for 100ms
            if (records.isEmpty()) {
                continue;
            }
            for (ConsumerRecord<String, String> record : records) 
            {
                // 5. Process each message 
                String data = record.value();

                //debug message so I can tell restock is functioning
                System.out.println("Restocking " + data);

                //restocking whichever game was sent to us by restock topic
                //was using a switch statement for this before but interactions with the .equals function was creating issues
                if (data.equals("Xenoblade Chronicles X Definitive Edition"))
                { 
                    GameDatabase.restock(1);
                }
                else if (data.equals("Mario Kart World"))
                {
                    GameDatabase.restock(2);
                }
                else if (data.equals("Donkey Kong Bananza"))
                {
                    GameDatabase.restock(3);
                }
                else if (data.equals("Metriod Prime 4 Corruption"))
                {
                    GameDatabase.restock(4);
                }
            }
        }
    }
}
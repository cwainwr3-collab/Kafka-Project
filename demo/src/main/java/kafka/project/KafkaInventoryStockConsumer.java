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

//This is the inventory stock consumer which retrieves data from the inventory topic and uses it to edit our database 
//If it detects stock has reached zero it sends data to the restock topic
public class KafkaInventoryStockConsumer
{
    private static final Logger logger = LoggerFactory.getLogger(KafkaInventoryStockConsumer.class);

    public static void main(String[] args) 
    {
        //Configure Kafka Consumer properties
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092"); // Replace with your Kafka broker address
        props.put("group.id", "inventory-consumer-group"); // Replace with a unique group ID
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        //Create Kafka Consumer
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        //Subscribe to topic
        String topic = "inventory"; 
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
                //Process each message 
                String data = record.value();

                //creating producer in case we need to send data to restock topic
                Properties proProps = new Properties();
                proProps.put("bootstrap.servers", "localhost:9092");
                proProps.put("linger.ms", 1);
                proProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
                proProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

                Producer<String, String> producer = new KafkaProducer<>(proProps);


                //usually one might do proper database operations with a database residing on a server somewhere but, for this I'll use a class hard-coded with preset values to it
                //taking whichever game the consumer recieved data on and lowering its stock
                //if the game's stock hits 0, then we send data to restock topic for restock consumer to handle
                System.out.println("Reducing "+ data + "'s stock by 1");

                //for each option, lowers the stock, prints out a debug message, and if stock has hit zero, sends an event to the restock topic
                if (data.equals("Xenoblade Chronicles X Definitive Edition"))
                { 
                    GameDatabase.lowerStock(1);
                    System.out.println(GameDatabase.getStock(1));
                    if(GameDatabase.getStock(1) == 0)
                    {
                        producer.send(new ProducerRecord<String, String>("restock", data));
                    }
                }
                else if (data.equals("Mario Kart World"))
                {
                    GameDatabase.lowerStock(2);
                    System.out.println(GameDatabase.getStock(2));
                    if(GameDatabase.getStock(2) ==0)
                    {
                        producer.send(new ProducerRecord<String, String>("restock", data));
                    }
                }
                else if (data.equals("Donkey Kong Bananza"))
                {
                    GameDatabase.lowerStock(3);
                    System.out.println(GameDatabase.getStock(3));
                    if(GameDatabase.getStock(3) == 0)
                    {
                        producer.send(new ProducerRecord<String, String>("restock", data));
                    }
                }
                else if (data.equals("Metriod Prime 4 Corruption"))
                {
                    GameDatabase.lowerStock(4);
                    System.out.println(GameDatabase.getStock(4));
                    if(GameDatabase.getStock(4) == 0)
                    {
                        producer.send(new ProducerRecord<String, String>("restock", data));
                    }
                }
            }
            
        }
    }
}
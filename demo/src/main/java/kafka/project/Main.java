package kafka.project;

import java.util.*;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

//NOTE TO SELF: do not launch seperately, this and our inventory related consumers must be launched in the same instance or else our database will not function as intended

//This is our terminal ui and our producer 
//whichever game selected here will send a string of email and game title to the orders topic which is parsed by the consumers
public class Main {
    public static void main(String[] args) 
    {



        //creating our producer and properties
        Properties proProps = new Properties();
        proProps.put("bootstrap.servers", "localhost:9092");
        proProps.put("linger.ms", 1);
        proProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        proProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        Producer<String, String> producer = new KafkaProducer<>(proProps);

        //creating scanner for selection
        Scanner kb = new Scanner(System.in);

        int select = -1;
        //this loop keeps the user within the menu, picking out games, unless they select the exit option 0
        while(select!=0)
        {
            //selection will send an email to the buyer telling them what game they bought. Ideally email would be linked to an account system but here its hard-coded for testing
            switch(select)
            {
                case 1: producer.send(new ProducerRecord<String, String>("orders", "cwainwr3@emich.edu,Xenoblade Chronicles X Definitive Edition"));
                break;
                case 2: producer.send(new ProducerRecord<String, String>("orders", "cwainwr3@emich.edu,Mario Kart World"));
                break;
                case 3: producer.send(new ProducerRecord<String, String>("orders", "cwainwr3@emich.edu,Donkey Kong Bananza"));
                break;
                case 4: producer.send(new ProducerRecord<String, String>("orders", "cwainwr3@emich.edu,Metriod Prime 4 Corruption"));
                break;
            }
            producer.flush();//supposedly this is important?

            //delaying so our consumers can update items before we reprint
            try {
                java.util.concurrent.TimeUnit.SECONDS.sleep(1);
            } catch (InterruptedException e){
                System.out.println("your pause broke the code bruh");
            }
            PrintMenu();
            select = kb.nextInt();

        }
        
        

        
        producer.close();
    }

    //method for printing our menu 
    public static void PrintMenu()
    {
        System.out.println("---------------================ Chris' Online Game Store ================---------------");
        System.out.println("                                                                Account:cwainwr3@emich.edu");
        System.out.println();
        System.out.println("1. Xenoblade Chronicles X Definitive Edition                                    $59.99      "+ GameDatabase.getStock(1)+ " remaining");
        System.out.println("2. Mario Kart World                                                             $79.99      "+ GameDatabase.getStock(2)+ " remaining");
        System.out.println("3. Donkey Kong Bananza                                                          $69.99      "+ GameDatabase.getStock(3)+ " remaining");
        System.out.println("4. Metriod Prime 4 Corruption                                                   $59.99      "+ GameDatabase.getStock(4)+ " remaining");
        System.out.println("0. Exit Store");
        System.out.println();
        System.out.println("Please enter the number of the game you would like to purchase");
    }
}
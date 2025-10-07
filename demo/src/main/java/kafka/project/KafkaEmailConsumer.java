package kafka.project;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.simplejavamail.api.email.Email;
import org.simplejavamail.email.EmailBuilder;
import org.simplejavamail.api.mailer.Mailer;
import org.simplejavamail.mailer.MailerBuilder;

import java.util.Properties;
import java.util.Arrays;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


//NOTE TO SELF: EMAIL WILL NOT SEND UNLESS YOU ARE LOGED INTO MAILERSEND.COM, OTHERWISE NOTHING WILL HAPPEN

//This is the email consumer, it takes the data from orders and seperates it to be used in an email, which is then sent to my email
//Demonstrates kafka being a middleman for information
public class KafkaEmailConsumer 
{

    private static final Logger logger = LoggerFactory.getLogger(KafkaEmailConsumer.class);

    public static void main(String[] args) {

        //Configure Kafka Consumer properties
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092"); // Replace with your Kafka broker address
        props.put("group.id", "order-consumer-group"); // Replace with a unique group ID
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
                String emailData = record.value();

                //Debug message to see that consumer retrieved data
                System.out.println("sending email" + emailData);
                
                //creating variables to seperate data
                String address = "";
                String game = "";

                //Seperating data so that emails can change dynamically
                for(int i = 0; i < emailData.length(); i++)
                {
                    if(emailData.charAt(i) == ',')
                    {
                        address = emailData.substring(0, i);
                        game = emailData.substring(i+1, emailData.length());
                        break;
                    }
                }

                //creating email with information given by orders topic
                Email email = EmailBuilder.startingBlank()
                .from("MS_rXxo51@test-86org8e2vdngew13.mlsender.net")
                .to(address)
                .withSubject("Order Complete")
                .withPlainText("Thank you for your purchase of " + game + "!")
                .buildEmail();

                //setting up Mailer through mailersend.net
                Mailer mailer = MailerBuilder
                .withSMTPServer("smtp.mailersend.net", 587, "MS_rXxo51@test-86org8e2vdngew13.mlsender.net", "mssp.Qnjpxz9.ynrw7gynk0k42k8e.cE5SMZI")
                .buildMailer();

                //sending the email
                mailer.sendMail(email);
            }
        }
    }
}
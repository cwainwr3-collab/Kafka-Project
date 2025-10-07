package kafka.project;

//This launches our Driver program with all of our Consumers at the same time (Except for the analytics, which should be launched seperately for a seperate readable terminal)

//For this code, I relied on a version of kafka and zookeeper already installed and running on my pc before launching it
//Additionally the topics: "orders", "inventory", and "restock" were already created in the kafka terminal
public class MasterMain 
{
    public static void main(String[] args) 
    {
        //creating all of our threads to run together
        Thread thread1 = new Thread(() -> Main.main(null));
        Thread thread2 = new Thread(() -> KafkaEmailConsumer.main(null));
        Thread thread3 = new Thread(() -> KafkaInventoryConsumer.main(null));
        Thread thread4 = new Thread(() -> KafkaInventoryStockConsumer.main(null));
        Thread thread5 = new Thread(() -> KafkaRestockConsumer.main(null));
        //Thread thread6 = new Thread(() -> KafkaAnalyticStream.main(null));    // this should be launched seperately so that the console is easier to read

        
        thread2.start();
        thread3.start();
        thread4.start();
        thread5.start();
        //thread6.start(); //again launch seperately

        //starting thread1 last so that all our consumers and such have time to get up before user enters values
        thread1.start();
    }
}

package kafka.project;

//This is really quickly put together "database", it is NOT good and NOT scaleable but it does work for demonstrating Kafka's capabilities 
public class GameDatabase 
{
    //Our stocks
    private static int xenobladeStock = 3;
    private static int marioStock = 5;
    private static int kongStock = 1;
    private static int metriodStock = 4;

    //method to get stock of given game
    public static synchronized int getStock(int select)
    {
        switch(select)
        {
            case 1: return xenobladeStock;
            case 2: return marioStock;
            case 3: return kongStock;
            case 4: return metriodStock;
        }
        //if i mess up and use a number which has no case
        return -1;
    }

    //method to lower stock of given game
    public static synchronized void lowerStock(int select)
    {
        switch(select)
        {
            case 1: xenobladeStock--;
                    break;
            case 2: marioStock--;
                    break;
            case 3: kongStock--;
                    break;
            case 4: metriodStock--;
                    
        }
    }

    //method to restock a given game
    public static synchronized void restock(int select)
    {
        switch(select)
        {
            case 1: xenobladeStock = xenobladeStock + 10;
                    break;
            case 2: marioStock = marioStock + 10;
                    break;
            case 3: kongStock = kongStock + 10;
                    break;
            case 4: metriodStock = metriodStock + 10;
        }
    }
}

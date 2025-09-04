// :: is called path separator in rust , items access ke kaam aata hai modules,crate etc.
use dotenv::dotenv;
use std::{env};
use tokio;
use tokio_tungstenite::{connect_async,tungstenite::protocol::Message};
use futures_util::{SinkExt,StreamExt};
use serde::{Deserialize, Serialize};
use serde_json;
use redis::Commands;

#[derive(Serialize,Deserialize,Debug)]
struct WsSubscribeMessage {
    #[serde(rename = "apiKey")]
    api_key: String,
    method: String,
    tokens: Vec<String>,
}

#[tokio::main]
async fn main() {
    // loads the env variables from the .env file 
    dotenv().ok();
    const TRACKED_WALLET_KEY :&str = "tracked_wallets";
    const TRADES_CHANNEL: &str = "trades_channel";

    // This returns a Result<T,E> type so we use expect to handle the error if the variable is not found
    // if the variable is not found it will panic with the message provided in expect
    let ws_url = env::var("COINVERA_WS_ENDPOINT").expect("COINVERA_WS_ENDPOINT must be set in .env file");

    let coinvera_api_key = env::var("COINVERA_API_KEY").expect("COINVERA_API_KEY must be set in .env file");

    let redis_url = env::var("REDIS_URL").expect("REDIS_URL must be set in .env file");

    println!("Connecting to WS SERVER at {}",ws_url);

    let connection_result = connect_async(ws_url).await;

    // This creates a client but the connecton is not opened yet.
    let client = redis::Client::open(redis_url).expect("Failed to create Redis client");

    let mut con = client.get_connection().expect("Failed to connect to Redis");

    let (ws_stream,_) = match connection_result{
        Ok((stream,response))=>{
            (stream,response)
        }
        Err(e)=>{
            eprint!("Error during connection to WebSocket server: {}",e);
            return;
        }
    };

    // split stream into write and read
    let(mut write,mut read) = ws_stream.split();

    // Creating MPSC Channel 
    let (tx,mut rx) = tokio::sync::mpsc::channel::<Message>(100);

    // spawning threads to handle message pings``
    tokio::spawn(async move{
        let mut write = write ;
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30));
        loop{
            tokio::select!{
                Some(message) = rx.recv()=>{
                    if let Err(e) = write.send(message).await{
                        eprintln!("Error sending message: {}",e);
                        return;
                    }
                }
                // Periodic ping message
                _ = interval.tick()=> {
                    if let Err(e) = write.send(Message::Ping(vec![])).await{
                        eprintln!("Error sending ping: {}",e);
                        return;
                    }
                }
            }
        }
    });

    let wallets :Vec<String> = match con.get::<_,String>(TRACKED_WALLET_KEY){
        Ok(json_string)=>{
            // if let Ok(parsed) = serde_json::from_str::<Vec<String>>(&json_string){
            //     parsed
            // }else{
            //     eprintln!("Failed to parse tracked wallets JSON");
            //     vec![]  
            // }
            match serde_json::from_str::<Vec<String>>(&json_string){
                Ok(parsed)=>parsed,
                Err(e)=>{
                    eprintln!("Failed to parse tracked wallets JSON: {}", e);
                    vec![]
                }
            }
        },
        Err(e)=>{
            eprintln!("Failed to get tracked wallets from Redis: {}", e);
            vec![]
        }
    };

    println!("Currently tracking wallets: {:?}",wallets);

    let subscribe_message = WsSubscribeMessage{
        api_key: coinvera_api_key,
        method: "subscribeTrade".into(),
        tokens: wallets,
    };

    let message = serde_json::to_string(&subscribe_message).expect("Failed to serialize subscribe message");

    if let Err(e)= tx.send(Message::Text(message.into())).await{
        eprintln!("Error sending subscribe message: {}",e);
        return;
    }

    while let Some(message) = read.next().await{
        match message{
            Ok(message)=>{
                print!("Received a message: {:?}",message);
                if let Ok(text) = message.to_text(){
                    println!("Received raw message: {}", text);
                    let publish_result: redis::RedisResult<usize> = con.publish(TRADES_CHANNEL, text);

                    match publish_result{
                        Ok(res)=>{
                            if res == 0 {
                                println!("No subscribers for channel: {}", TRADES_CHANNEL);
                            }else{
                                println!("Message published to Redis channel: {}", TRADES_CHANNEL);
                            }
                        }
                        Err(e)=>{
                            eprintln!("Failed to publish message to Redis: {}", e);
                        }
                    }
                    //     eprintln!("Failed to publish message to Redis: {}", e);
                    // }else{
                    //     println!("Message published to Redis channel: {}", TRADES_CHANNEL);
                    // }
                }
                if message.is_pong(){
                    println!("Received Pong");
                }
            },
            Err(e)=>{
                println!("Error receiving message: {}",e);
            }
        }
    }
}

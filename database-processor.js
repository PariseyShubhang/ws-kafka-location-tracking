import { kafkaClient } from "./kafka-client";

async function init(){
    const kafkaConsumer = kafkaClient.consumer({groupId:'database-processor'})
    await kafkaConsumer.connect()
    console.log('Kafka consumer connected successfully.')

    await kafkaConsumer.subscribe({topic:'location-updates',fromBeginning:true})
    console.log('Kafka consumer subscribed to topic: location-updates')

    kafkaConsumer.run({
        eachMessage:async({topic,partition,message,heartbeat})=>{
            const locationData = JSON.parse(message.value.toString())
            console.log(`insert into Db location`, locationData)
            await heartbeat() // send heartbeat to Kafka to keep the consumer session active

        }
    })
}
import http from 'node:http'
import express from 'express'
import {Server} from 'socket.io'
import path from 'node:path'
import {kafkaClient} from './kafka-client.js'

async function main() {
    const PORT = process.env.PORT??8080

    const app = express()
    const io = new Server()
    const server = http.createServer(app)

    io.attach(server)

    const kafkaProducer = kafkaClient.producer()
    await kafkaProducer.connect()
    console.log('Kafka producer connected successfully.')

    const kafkaConsumer = kafkaClient.consumer({groupId:'socket-server-${PORT}'})
    await kafkaConsumer.connect()
    console.log('Kafka consumer connected successfully.')

    await kafkaConsumer.subscribe({topic:'location-updates',fromBeginning:true})
    console.log('Kafka consumer subscribed to topic: location-updates')

    kafkaConsumer.run({
        eachMessage:async({topic,partition,message,heartbeat})=>{
            const locationData = JSON.parse(message.value.toString())
            console.log(`Received message from Kafka topic ${topic}:`, locationData)
            await heartbeat() // send heartbeat to Kafka to keep the consumer session active
            // Broadcast the location update to all connected clients
            io.emit('server:location:update', {id:locationData.id,...locationData})
        }
    })

    io.on('connection',(socket)=>{
        console.log(`a user connected:${socket.id}`)
        socket.on('client:location:update',async(locationData)=>{
            const {latitude,longitude} = locationData
            console.log('Received location update from client:', locationData);
            // Broadcast the location update to all other connected clients
            // socket.broadcast.emit('server:location:update', locationData);
            // insead of broadcasting to all clients, we can send the location update to a specific topic in Kafka
            await kafkaProducer.send({
                topic:'location-updates',
                messages:[
                    {
                        key:socket.id,
                        value:JSON.stringify(locationData)
                    }
                ]
            })
        })
    })

    app.use(express.static(path.resolve('./public')))

    app.get('/health',(req,res)=>{
        return res.json({helthy:true})
    })

    server.listen(PORT,()=>{
        console.log(`server is listening on http://localhost:${PORT}`)
    })

}
main()
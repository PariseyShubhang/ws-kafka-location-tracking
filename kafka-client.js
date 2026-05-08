import { Kafka } from "kafkajs";

export const kafkaClient = new Kafka({
    clientId: "location-tracking-app",
    brokers: ["localhost:9092"],
});
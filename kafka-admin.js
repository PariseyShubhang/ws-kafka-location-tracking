import { kafkaClient } from "./kafka-client.js"; 

async function setup() {
    const admin = kafkaClient.admin();

    console.log("Connecting to Kafka...");
    await admin.connect();
    console.log("Connected to Kafka. Fetching topics...");

    await admin.createTopics({
        topics: [
            {
                topic: "location-updates",
                numPartitions: 2,
                replicationFactor: 1,
            },
        ],
    });

    console.log("Topics created successfully.");
    await admin.disconnect();
    console.log("Disconnected from Kafka.");
}
setup()
import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'message-tracker',
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'message-tracker' });

async function runConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'chat-messages', fromBeginning: true });
  // await consumer.subscribe({ topic: 'orders', fromBeginning: true });
  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = JSON.parse(message.value.toString());
      console.log(
        `📦 Received message: ${order.text} x ${order.type} from ${order.chat_id}, ${order.id}`
        // `📦 Received order: ${order.quantity} x ${order.item} from ${order.user}`
      );
    },
  });
}

runConsumer().catch(console.error);
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { v4 as uuidv4 } from 'uuid';

async function producerStart() {
    const producer = new KafkaJS.Kafka().producer({
        'bootstrap.servers': 'localhost:9092',
    });
      
    await producer.connect();

    const order = {
        order_id: uuidv4(),
        user: 'sora',
        item: 'butter',
        quantity: 2,
    };
      
    const value = JSON.stringify(order);
      
    try {
        const report = await producer.send({
            topic: 'orders',
            messages: [
                {
                    value: Buffer.from(value),
                },
            ],
        });
      
        console.log('✅ Message delivered:', report);
        // console.log(`✅ Delivered: ${report.value}`);
        // console.log(
        //     `✅ Delivered to ${report.topicName} : partition ${report.partition} : at offset ${report.offset}`
        // );
    } catch (err) {
        console.error('❌ Delivery failed:', err);
    } finally {
        producer.flush();
    }
      
}

producerStart()
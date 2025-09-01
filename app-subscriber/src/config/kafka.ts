import { Kafka, Consumer, EachMessagePayload } from 'kafkajs';
import { logger } from '../utils/logger';

export class KafkaManager {
  private kafka: Kafka;
  private consumer: Consumer;

  constructor() {
    this.kafka = new Kafka({
      clientId: 'app-subscriber',
      brokers: [process.env.KAFKA_BROKERS || 'kafka:9092'],
      retry: {
        initialRetryTime: 100,
        retries: 8
      }
    });

    this.consumer = this.kafka.consumer({
      groupId: 'app-subscriber-group',
      sessionTimeout: 30000,
      heartbeatInterval: 3000,
    });

    logger.info('Kafka manager initialized');
  }

  async connect(): Promise<void> {
    await this.consumer.connect();
    logger.info('Kafka consumer connected');
  }

  async subscribe(topic: string): Promise<void> {
    await this.consumer.subscribe({
      topic,
      fromBeginning: false
    });
    logger.info(`Subscribed to topic: ${topic}`);
  }

  async startConsuming(messageHandler: (payload: EachMessagePayload) => Promise<void>): Promise<void> {
    await this.consumer.run({
      eachMessage: async (payload) => {
        try {
          await messageHandler(payload);
        } catch (error) {
          logger.error('Error processing message:', error);
          // メッセージ処理に失敗した場合も続行する
          // 実際のプロダクション環境では、より詳細なエラーハンドリングが必要
        }
      }
    });
    
    logger.info('Started consuming messages');
  }

  async disconnect(): Promise<void> {
    await this.consumer.disconnect();
    logger.info('Kafka consumer disconnected');
  }

  async pause(): Promise<void> {
    this.consumer.pause([{ topic: process.env.KAFKA_TOPIC || 'request-events' }]);
    logger.info('Kafka consumer paused');
  }

  async resume(): Promise<void> {
    this.consumer.resume([{ topic: process.env.KAFKA_TOPIC || 'request-events' }]);
    logger.info('Kafka consumer resumed');
  }
}
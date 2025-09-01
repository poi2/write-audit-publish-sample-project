import dotenv from 'dotenv';
import { KafkaManager } from './config/kafka';
import { DatabaseManager } from './config/database';
import { EventProcessor } from './services/EventProcessor';
import { logger } from './utils/logger';

// 環境変数を読み込み
dotenv.config();

class AppSubscriber {
  private kafkaManager: KafkaManager;
  private databaseManager: DatabaseManager;
  private eventProcessor: EventProcessor;
  private isShuttingDown = false;

  constructor() {
    this.kafkaManager = new KafkaManager();
    this.databaseManager = new DatabaseManager();
    this.eventProcessor = new EventProcessor(this.databaseManager);
  }

  async start(): Promise<void> {
    try {
      logger.info('Starting App Subscriber...');

      // データベース接続確認
      const dbHealth = await this.eventProcessor.healthCheck();
      if (!dbHealth) {
        throw new Error('Database health check failed');
      }

      // Kafka接続
      await this.kafkaManager.connect();
      
      // トピック購読
      const topic = process.env.KAFKA_TOPIC || 'request-events';
      await this.kafkaManager.subscribe(topic);

      // メッセージ消費開始
      await this.kafkaManager.startConsuming(
        async (payload) => {
          if (!this.isShuttingDown) {
            await this.eventProcessor.processMessage(payload);
          }
        }
      );

      logger.info('App Subscriber started successfully');

    } catch (error) {
      logger.error('Failed to start App Subscriber:', error);
      await this.shutdown();
      process.exit(1);
    }
  }

  async shutdown(): Promise<void> {
    if (this.isShuttingDown) {
      return;
    }

    this.isShuttingDown = true;
    logger.info('Shutting down App Subscriber...');

    try {
      await this.kafkaManager.disconnect();
      await this.databaseManager.close();
      logger.info('App Subscriber shut down successfully');
    } catch (error) {
      logger.error('Error during shutdown:', error);
    }
  }

  private setupGracefulShutdown(): void {
    const shutdownSignals = ['SIGTERM', 'SIGINT', 'SIGUSR2'];
    
    shutdownSignals.forEach((signal) => {
      process.on(signal, async () => {
        logger.info(`Received ${signal}, starting graceful shutdown...`);
        await this.shutdown();
        process.exit(0);
      });
    });

    // 未処理の例外をキャッチ
    process.on('uncaughtException', (error) => {
      logger.error('Uncaught Exception:', error);
      this.shutdown().then(() => process.exit(1));
    });

    process.on('unhandledRejection', (reason, promise) => {
      logger.error('Unhandled Rejection at:', promise, 'reason:', reason);
      this.shutdown().then(() => process.exit(1));
    });
  }
}

// アプリケーション起動
async function main() {
  const appSubscriber = new AppSubscriber();
  
  // グレースフルシャットダウンの設定
  appSubscriber['setupGracefulShutdown']();
  
  await appSubscriber.start();
}

// メイン関数実行
if (require.main === module) {
  main().catch((error) => {
    logger.error('Failed to start application:', error);
    process.exit(1);
  });
}
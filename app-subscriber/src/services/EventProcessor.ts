import { EachMessagePayload } from 'kafkajs';
import { DatabaseManager } from '../config/database';
import { RequestEvent, DebeziumMessage } from '../types/RequestEvent';
import { logger } from '../utils/logger';

export class EventProcessor {
  constructor(private databaseManager: DatabaseManager) {}

  async processMessage(payload: EachMessagePayload): Promise<void> {
    const { topic, partition, message } = payload;
    
    if (!message.value) {
      logger.warn('Received empty message');
      return;
    }

    try {
      const messageValue = message.value.toString();
      logger.debug(`Processing message from ${topic}[${partition}]: ${messageValue}`);

      // メッセージがDebeziumからの場合とSparkからの直接送信の場合を処理
      let requestEvent: RequestEvent;
      
      try {
        // Debeziumメッセージとして解析を試行
        const debeziumMessage: DebeziumMessage = JSON.parse(messageValue);
        
        if (debeziumMessage.payload?.after) {
          requestEvent = debeziumMessage.payload.after;
        } else {
          logger.debug('No after data in Debezium message, skipping');
          return;
        }
      } catch {
        // Debeziumメッセージでない場合、直接のRequestEventとして解析
        try {
          requestEvent = JSON.parse(messageValue);
        } catch (parseError) {
          logger.error('Failed to parse message as RequestEvent:', parseError);
          return;
        }
      }

      // REQUEST_APPROVEDまたはREQUEST_REJECTEDイベントのみ処理
      if (!this.isResultEvent(requestEvent.event_type)) {
        logger.debug(`Skipping non-result event: ${requestEvent.event_type}`);
        return;
      }

      logger.info(`Processing ${requestEvent.event_type} event for request: ${requestEvent.request_id}`);

      // データベースに結果を挿入
      await this.databaseManager.insertRequestEvent(
        requestEvent.event_id,
        requestEvent.request_id,
        requestEvent.event_type,
        requestEvent.payload,
        requestEvent.user_id,
        requestEvent.created_at
      );

      logger.info(`Successfully processed ${requestEvent.event_type} event: ${requestEvent.request_id}`);

    } catch (error) {
      logger.error('Error processing message:', error);
      throw error; // 再スローして上位でハンドリング
    }
  }

  private isResultEvent(eventType: string): boolean {
    return eventType === 'REQUEST_APPROVED' || eventType === 'REQUEST_REJECTED';
  }

  async healthCheck(): Promise<boolean> {
    try {
      return await this.databaseManager.healthCheck();
    } catch (error) {
      logger.error('Health check failed:', error);
      return false;
    }
  }
}
import { Pool, PoolConfig } from 'pg';
import { logger } from '../utils/logger';

export class DatabaseManager {
  private pool: Pool;

  constructor() {
    const config: PoolConfig = {
      host: process.env.POSTGRES_HOST || 'postgres',
      port: parseInt(process.env.POSTGRES_PORT || '5432'),
      database: process.env.POSTGRES_DB || 'pochitto_ehon_db',
      user: process.env.POSTGRES_USER || 'postgres',
      password: process.env.POSTGRES_PASSWORD || 'postgres',
      max: 10,
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 2000,
    };

    this.pool = new Pool(config);
    this.pool.on('error', (err) => {
      logger.error('Unexpected error on idle client', err);
    });

    logger.info('Database pool initialized');
  }

  async insertRequestEvent(
    eventId: string,
    requestId: string,
    eventType: string,
    payload: object,
    userId: string,
    createdAt: string
  ): Promise<void> {
    const client = await this.pool.connect();
    
    try {
      const query = `
        INSERT INTO request_event (event_id, request_id, event_type, payload, user_id, created_at)
        VALUES ($1, $2, $3, $4, $5, $6)
      `;
      
      const values = [
        eventId,
        requestId,
        eventType,
        JSON.stringify(payload),
        userId,
        createdAt
      ];

      await client.query(query, values);
      
      logger.info(`Inserted request event: ${eventType} for request ${requestId}`);
    } catch (error) {
      logger.error('Error inserting request event:', error);
      throw error;
    } finally {
      client.release();
    }
  }

  async healthCheck(): Promise<boolean> {
    const client = await this.pool.connect();
    
    try {
      await client.query('SELECT 1');
      return true;
    } catch (error) {
      logger.error('Database health check failed:', error);
      return false;
    } finally {
      client.release();
    }
  }

  async close(): Promise<void> {
    await this.pool.end();
    logger.info('Database pool closed');
  }
}
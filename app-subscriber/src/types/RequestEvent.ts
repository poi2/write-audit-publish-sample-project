export interface RequestPayload {
  book_id?: string;
  book_title?: string;
  reason?: string;
  reason_code?: string;
  message?: string;
}

export interface RequestEvent {
  event_id: string;
  request_id: string;
  event_type: string;
  payload: RequestPayload;
  user_id: string;
  created_at: string;
}

export interface DebeziumMessage {
  payload: {
    before?: RequestEvent;
    after?: RequestEvent;
    op: string;
    ts_ms: number;
  };
}
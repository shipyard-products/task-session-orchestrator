export interface Env {
  TASK_SESSIONS: DurableObjectNamespace;
  ACCOUNTS_JWKS_URL?: string;
  JWT_ACCESS_SECRET?: string;
  TASK_SCHEDULER_TOKEN?: string;
}

export interface Principal {
  sub: string;
  email?: string;
  roles?: string[];
}

export interface NamespaceRecord {
  id: string;
  owner_id: string;
  name: string;
  metadata: Record<string, unknown>;
  created_at: string;
  updated_at: string;
}

export interface SessionRecord {
  id: string;
  namespace_id: string;
  owner_id: string;
  title: string;
  status: string;
  client_request_id?: string;
  metadata: Record<string, unknown>;
  last_seq: number;
  created_at: string;
  updated_at: string;
}

export interface SessionEventRecord {
  id: string;
  session_id: string;
  seq: number;
  run_id?: string;
  event_type: string;
  client_request_id?: string;
  payload: Record<string, unknown>;
  created_at: string;
}

export interface TaskRunRecord {
  id: string;
  session_id: string;
  namespace_id: string;
  owner_id: string;
  status: string;
  client_request_id?: string;
  input: Record<string, unknown>;
  worker_id?: string;
  lease_token?: string;
  lease_expires_at?: string | null;
  created_at: string;
  updated_at: string;
}

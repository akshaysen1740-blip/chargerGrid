import pg from 'pg';
import { config } from './config.js';

// Postgres returns NUMERIC as string to avoid float precision loss. For a learning
// project we parse it to Number. (Phase 3 / payments: store money as integer paise!)
pg.types.setTypeParser(1700, (value) => Number(value));

export const pool = new pg.Pool({ connectionString: config.databaseUrl });
export const query = (text, params) => pool.query(text, params);

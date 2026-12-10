import path from 'node:path';
import { fileURLToPath } from 'node:url';
import dotenv from 'dotenv';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// Ensure root .env is loaded before importing the shared DB connection regardless of CWD
dotenv.config({ path: path.resolve(__dirname, '../../.env') });
dotenv.config();

export { and, db, eq, inArray, pool } from '../../server/src/db/index.js';
export * as schema from '../../server/src/db/schema.js';

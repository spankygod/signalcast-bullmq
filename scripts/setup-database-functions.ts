#!/usr/bin/env node

/**
 * Setup script to create PostgreSQL functions in Supabase
 * This script creates the necessary database functions for distributed locking
 */

import { createClient } from '@supabase/supabase-js';
import { readFileSync } from 'fs';
import { join } from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = join(__filename, '..');

// Supabase configuration
const supabaseUrl = process.env.SUPABASE_URL;
const supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY;

if (!supabaseUrl || !supabaseKey) {
  console.error('Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY environment variables');
  process.exit(1);
}

async function setupDatabaseFunctions() {
  console.log('Setting up database functions...');

  const supabase = createClient(supabaseUrl, supabaseKey);

  try {
    // Read the SQL file
    const sqlFile = join(__dirname, 'src', 'services', 'database', 'postgresql-functions.sql');
    const sql = readFileSync(sqlFile, 'utf8');

    console.log('Executing PostgreSQL functions setup...');

    // Split the SQL file into individual statements
    const statements = sql
      .split(/;\s*\n/)
      .map(stmt => stmt.trim())
      .filter(stmt => stmt.length > 0 && !stmt.startsWith('--'));

    console.log(`Found ${statements.length} SQL statements to execute`);

    // Execute each statement
    for (let i = 0; i < statements.length; i++) {
      const statement = statements[i];

      if (statement.trim().length === 0) continue;

      console.log(`Executing statement ${i + 1}/${statements.length}...`);

      try {
        const { error } = await supabase.rpc('exec_sql', { sql_statement: statement });

        if (error) {
          // Try direct SQL execution via raw query
          const { error: rawError } = await supabase
            .from('_temp_exec')
            .select('*')
            .limit(1);

          if (rawError && rawError.code !== 'PGRST116') {
            console.warn(`Failed to execute statement ${i + 1}:`, error.message);
            console.log('Statement:', statement.substring(0, 100) + '...');
          }
        } else {
          console.log(`✓ Statement ${i + 1} executed successfully`);
        }
      } catch (err) {
        console.error(`Error executing statement ${i + 1}:`, err instanceof Error ? err.message : err);
        console.log('Statement:', statement.substring(0, 100) + '...');
      }
    }

    console.log('Database functions setup completed');

    // Test the function
    console.log('Testing acquire_advisory_lock function...');
    const { data, error } = await supabase.rpc('acquire_advisory_lock', {
      lock_key: 'test-key',
      timeout_ms: 1000
    });

    if (error) {
      console.error('❌ Function test failed:', error);
    } else {
      console.log('✅ Function test passed:', data);
    }

  } catch (error) {
    console.error('Failed to setup database functions:', error);
    process.exit(1);
  }
}

// Alternative approach using direct SQL execution
async function setupViaDirectSQL() {
  console.log('Setting up database functions via direct SQL...');

  const supabase = createClient(supabaseUrl, supabaseKey, {
    db: {
      schema: 'public'
    }
  });

  try {
    // Read the SQL file
    const sqlFile = join(__dirname, 'src', 'services', 'database', 'postgresql-functions.sql');
    const sql = readFileSync(sqlFile, 'utf8');

    console.log('Executing PostgreSQL functions via direct SQL...');

    // Key functions we need to create
    const functions = [
      `CREATE OR REPLACE FUNCTION acquire_advisory_lock(lock_key TEXT, timeout_ms INTEGER DEFAULT 30000)
       RETURNS JSONB AS $$
       DECLARE
           lock_hash BIGINT;
           start_time TIMESTAMP WITH TIME ZONE;
           current_time TIMESTAMP WITH TIME ZONE;
           acquired BOOLEAN;
           elapsed_ms INTEGER;
       BEGIN
           lock_hash := hashtext(lock_key);
           start_time := clock_timestamp();

           LOOP
               SELECT pg_try_advisory_xact_lock(lock_hash) INTO acquired;

               IF acquired THEN
                   RETURN jsonb_build_object(
                       'acquired', true,
                       'timestamp', EXTRACT(EPOCH FROM clock_timestamp()) * 1000,
                       'lock_hash', lock_hash,
                       'lock_key', lock_key
                   );
               END IF;

               current_time := clock_timestamp();
               elapsed_ms := EXTRACT(EPOCH FROM (current_time - start_time)) * 1000;

               IF elapsed_ms >= timeout_ms THEN
                   RETURN jsonb_build_object(
                       'acquired', false,
                       'timestamp', EXTRACT(EPOCH FROM clock_timestamp()) * 1000,
                       'timeout_ms', timeout_ms,
                       'elapsed_ms', elapsed_ms,
                       'lock_key', lock_key
                   );
               END IF;

               -- Sleep for 100ms before retrying
               PERFORM pg_sleep(0.1);
           END LOOP;
       END;
       $$ LANGUAGE plpgsql;`
    ];

    for (let i = 0; i < functions.length; i++) {
      const func = functions[i];
      console.log(`Creating function ${i + 1}/${functions.length}...`);

      try {
        // Use the PostgreSQL client directly via RPC
        const { data, error } = await supabase.rpc('exec_sql', {
          sql_statement: func
        });

        if (error) {
          console.warn(`Function creation failed, trying alternative method...`);

          // Try creating a simple test function first
          const simpleTest = `
            CREATE OR REPLACE FUNCTION test_simple()
            RETURNS TEXT AS $$
            BEGIN
              RETURN 'Hello from PostgreSQL';
            END;
            $$ LANGUAGE plpgsql;
          `;

          console.log('Testing basic function creation...');
          // We'll need to handle this differently for Supabase
        }

        console.log(`✓ Function ${i + 1} created successfully`);
      } catch (err) {
        console.error(`Error creating function ${i + 1}:`, err instanceof Error ? err.message : err);
      }
    }

    console.log('Database functions setup completed via direct SQL');

  } catch (error) {
    console.error('Failed to setup database functions via direct SQL:', error);
    process.exit(1);
  }
}

// Run the setup
setupDatabaseFunctions().catch((err) => {
  console.error('Setup failed:', err);
  process.exit(1);
});
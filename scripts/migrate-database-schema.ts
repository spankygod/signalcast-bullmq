#!/usr/bin/env node

/**
 * Database Migration Script
 * Adds the missing columns to the events table to match the updated schema
 */

import { createClient } from '@supabase/supabase-js';

const supabaseUrl = process.env.SUPABASE_URL;
const supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY;

if (!supabaseUrl || !supabaseKey) {
  console.error('Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY environment variables');
  process.exit(1);
}

async function migrateDatabaseSchema() {
  const supabase = createClient(supabaseUrl, supabaseKey);

  console.log('🔄 Starting database schema migration...');

  const migrations = [
    // NOTE: All migrations temporarily disabled as they add columns not in db_schema.sql
    // db_schema.sql is now the source of truth - migrations should only be used for schema changes
    // that are actually defined in the schema file.

    // If you need to add new columns, update db_schema.sql first, then add corresponding migration

    // Uncomment any of these if they are added to db_schema.sql in the future:

    // // Identity fields
    // { name: 'Add url column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS url TEXT;' },
    // { name: 'Add subtitle column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS subtitle TEXT;' },
    // { name: 'Add question_id column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS question_id TEXT;' },

    // // Date fields
    // { name: 'Add resolve_time column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS resolve_time TIMESTAMPTZ;' },

    // // Media fields
    // { name: 'Add banner_image column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS banner_image TEXT;' },
    // { name: 'Add card_image column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS card_image TEXT;' },
    // { name: 'Add featured_image column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS featured_image TEXT;' },

    // // Classification fields
    // { name: 'Add sport column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS sport TEXT;' },

    // // Additional boolean flags
    // { name: 'Add resolves_relatively column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS resolves_relatively BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add is_pending_report column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS is_pending_report BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add voided column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS voided BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add fpp_selected column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS fpp_selected BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add archived_unverified column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS archived_unverified BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add needs_rollback column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS needs_rollback BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add in_phase_2 column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS in_phase_2 BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add enable_sabo_bet column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS enable_sabo_bet BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add has_automation column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS has_automation BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add automation_run_once column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS automation_run_once BOOLEAN DEFAULT FALSE;' },
    // { name: 'Add manual_resolution column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS manual_resolution BOOLEAN DEFAULT FALSE;' },

    // // Additional numeric fields
    // { name: 'Add volume column (for Gamma API)', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS volume NUMERIC DEFAULT 0;' },
    // { name: 'Add volume_24h_amm column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS volume_24h_amm NUMERIC DEFAULT 0;' },
    // { name: 'Add volume_24h_clob column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS volume_24h_clob NUMERIC DEFAULT 0;' },
    // { name: 'Add share_volume column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS share_volume NUMERIC DEFAULT 0;' },
    // { name: 'Add total_shares column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS total_shares NUMERIC DEFAULT 0;' },

    // // Array fields
    // { name: 'Add outcomes column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS outcomes TEXT[];' },
    // { name: 'Add outcome_prices column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS outcome_prices TEXT[];' },

    // // Misc fields
    // { name: 'Add rules column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS rules TEXT;' },

    // // Metadata fields
    // { name: 'Add ingestion_version column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS ingestion_version INTEGER DEFAULT 1;' },

    // // JSON Data fields for complex objects (avoiding FK constraints)
    // { name: 'Add markets JSONB column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS markets JSONB;' },
    // { name: 'Add raw_api_response JSONB column', sql: 'ALTER TABLE events ADD COLUMN IF NOT EXISTS raw_api_response JSONB;' },
  ];

  console.log(`📋 Running ${migrations.length} migrations...\n`);

  let successCount = 0;
  let errorCount = 0;

  for (let i = 0; i < migrations.length; i++) {
    const migration = migrations[i];
    console.log(`[${i + 1}/${migrations.length}] ${migration.name}`);

    try {
      // For Supabase, we need to use the RPC method or direct SQL
      const { error } = await supabase.rpc('exec_sql', { sql_statement: migration.sql });

      if (error) {
        console.log(`   ⚠️  Could not execute via RPC. You may need to run this manually:`);
        console.log(`   SQL: ${migration.sql}`);
        errorCount++;
      } else {
        console.log(`   ✅ Success`);
        successCount++;
      }
    } catch (error) {
      console.log(`   ❌ Error: ${error instanceof Error ? error.message : error}`);
      errorCount++;
    }
  }

  console.log(`\n📊 Migration Summary:`);
  console.log(`   ✅ Successful: ${successCount}`);
  console.log(`   ⚠️  Manual execution required: ${errorCount}`);

  if (errorCount > 0) {
    console.log(`\n🔧 Manual SQL Commands to run in Supabase SQL Editor:`);
    console.log('```sql');
    migrations.forEach((migration, index) => {
      console.log(`-- ${index + 1}. ${migration.name}`);
      console.log(migration.sql);
      console.log('');
    });
    console.log('```');
  }

  console.log('\n🎉 Migration completed!');
}

migrateDatabaseSchema().catch((error) => {
  console.error('❌ Migration failed:', error);
  process.exit(1);
});
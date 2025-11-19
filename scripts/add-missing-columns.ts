#!/usr/bin/env node

/**
 * Script to add missing columns to the events table
 * This addresses schema mismatches between TypeScript types and database
 */

import { createClient } from '@supabase/supabase-js';

const supabaseUrl = process.env.SUPABASE_URL;
const supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY;

if (!supabaseUrl || !supabaseKey) {
  console.error('Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY environment variables');
  process.exit(1);
}

async function addMissingColumns() {
  const supabase = createClient(supabaseUrl, supabaseKey);

  console.log('Adding missing columns to events table...');

  try {
    // Add banner_image column if it doesn't exist
    console.log('Adding banner_image column...');

    // Using raw SQL via Supabase SQL Editor or direct execution
    const addColumnSQL = `
      DO $$
      BEGIN
        -- Add banner_image column if it doesn't exist
        IF NOT EXISTS (
          SELECT 1 FROM information_schema.columns
          WHERE table_name = 'events' AND column_name = 'banner_image'
        ) THEN
          ALTER TABLE events ADD COLUMN banner_image TEXT;
          RAISE NOTICE 'Added banner_image column';
        ELSE
          RAISE NOTICE 'banner_image column already exists';
        END IF;
      END $$;
    `;

    // Since we can't execute raw SQL directly via the client easily,
    // let's try using RPC or create a workaround
    console.log('Note: You may need to manually run this SQL in your Supabase SQL Editor:');
    console.log('```sql');
    console.log(addColumnSQL);
    console.log('```');

    // Test if we can access the events table
    console.log('\nTesting events table access...');
    const { data, error } = await supabase
      .from('events')
      .select('id, title')
      .limit(1);

    if (error) {
      console.error('❌ Cannot access events table:', error);
      console.log('This might be due to RLS policies or missing table.');
    } else {
      console.log('✅ Events table accessible');
      console.log('Sample data:', data);
    }

  } catch (error) {
    console.error('Failed to add missing columns:', error);
  }
}

addMissingColumns();
/**
 * Debug script to test tag processing logic
 */

// Mock the problematic tag data based on the error logs
const problematicTags = [
  {
    label: "Up or Down",
    // This tag has an ID but might be missing other properties
    id: "102127"
  },
  {
    label: "1H",
    // This tag has an ID but might be missing other properties
    id: "102175"
  },
  null, // This could be causing the issue
  undefined, // This could also be causing the issue
  "simple-tag", // String format
  {
    // Malformed object - missing id
    label: "Malformed Tag"
  }
];

function testTagProcessing() {
  console.log('Testing tag processing logic...\n');

  problematicTags.forEach((tag, index) => {
    console.log(`\n=== Testing Tag ${index} ===`);
    console.log('Raw tag:', tag);
    console.log('Type:', typeof tag);

    try {
      // Handle both string and PolymarketTag formats
      let tagLabel = typeof tag === 'string' ? tag : tag.label;
      console.log('Extracted label:', tagLabel);

      if (!tagLabel) {
        console.log('❌ Skipping tag with no label');
        return;
      }

      // Create a PolymarketTag object with generated ID
      const tagString = typeof tag === 'string' ? tag : tag.label;
      const tagSlug = typeof tag === 'string' ? tag : (tag.slug || tag.label);

      // Generate a proper ID based on the available data
      let tagId;
      if (typeof tag === 'string') {
        tagId = `tag-${tagString.toLowerCase().replace(/\s+/g, '-')}`;
      } else if (tag && tag.id) {
        tagId = String(tag.id);
      } else if (tagLabel) {
        tagId = `tag-${tagLabel.toLowerCase().replace(/\s+/g, '-')}`;
      } else {
        // Fallback: generate a unique ID
        tagId = `tag-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
      }

      console.log('Generated tagId:', tagId);

      const polymarketTag = {
        id: tagId,
        label: tagLabel,
        slug: tagSlug.toString().toLowerCase().replace(/\s+/g, '-'),
        forceShow: false,
        updatedAt: new Date().toISOString(),
      };

      console.log('✅ PolymarketTag created:', polymarketTag);

    } catch (error) {
      console.log('❌ Error processing tag:', error.message);
      console.log('Stack:', error.stack);
    }
  });
}

testTagProcessing();
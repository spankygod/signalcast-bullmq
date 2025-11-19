/**
 * Sports Event Filter
 * Comprehensive filtering to exclude sports-related events from processing
 * Handles Polymarket's unstable categorization by checking multiple fields
 */

import { PolymarketEvent, GammaEvent } from '../types';
import { logger } from './logger';

// =============================================================================
// Sports-Related Keywords and Patterns
// =============================================================================

// Sports keywords (case-insensitive)
const SPORTS_KEYWORDS = [
  // General sports terms
  'sport', 'sports', 'game', 'games', 'match', 'matches', 'team', 'teams',
  'player', 'players', 'score', 'scoring', 'winner', 'winners', 'champion',
  'championship', 'tournament', 'league', 'season', 'playoff', 'playoffs',

  // Specific sports
  'football', 'basketball', 'baseball', 'soccer', 'tennis', 'golf', 'hockey',
  'cricket', 'rugby', 'boxing', 'mma', 'ufc', 'wrestling', 'volleyball',
  'baseball', 'softball', 'swimming', 'track', 'field', 'skiing', 'snowboarding',
  'cycling', 'racing', 'nascar', 'f1', 'formula', 'moto', 'motorcycle',

  // Sports events and competitions
  'nfl', 'nba', 'mlb', 'nhl', 'mls', 'nba', 'ncaa', 'college', 'olympics',
  'world cup', 'super bowl', 'world series', 'stanley cup', 'nba finals',
  'march madness', 'final four', 'rose bowl', 'kentucky derby',

  // Sports betting terms
  'point spread', 'spread', 'over/under', 'moneyline', 'parlay', 'teaser',
  'handicap', 'odds', 'betting', 'wager', 'sportsbook',

  // Position/stats terms
  'touchdown', 'field goal', 'home run', 'strikeout', 'three-pointer',
  'free throw', 'goal', 'assist', 'rebound', 'strike', 'spare', 'eagle',
  'birdie', 'bogey', 'homerun', 'td', 'int', 'reception', 'rush',

  // Sports equipment/venues
  'stadium', 'arena', 'field', 'court', 'rink', 'track', 'course', 'diamond'
];

// Sports categories and subcategories
const SPORTS_CATEGORIES = [
  'sports', 'sport', 'athletics', 'competition', 'gaming',
  'esports', 'e-sports', 'video games', 'gaming'  // Sometimes categorized as sports
];

// Sports-related tags
const SPORTS_TAGS = [
  'sports', 'sport', 'athletics', 'competition', 'esports', 'gaming',
  'football', 'basketball', 'baseball', 'soccer', 'tennis', 'hockey',
  'nfl', 'nba', 'mlb', 'nhl', 'ufc', 'boxing', 'mma'
];

// =============================================================================
// Filter Functions
// =============================================================================

/**
 * Check if a string contains sports-related keywords
 */
function containsSportsKeywords(text: string | null | undefined): boolean {
  if (!text || typeof text !== 'string') {
    return false;
  }

  const normalizedText = text.toLowerCase();

  // Check each sports keyword
  for (const keyword of SPORTS_KEYWORDS) {
    if (normalizedText.includes(keyword.toLowerCase())) {
      logger.debug(`Sports keyword found: "${keyword}" in "${text}"`);
      return true;
    }
  }

  return false;
}

/**
 * Check if an array contains sports-related categories
 */
function containsSportsCategory(categories: string | string[] | null | undefined): boolean {
  if (!categories) return false;

  const categoryArray = Array.isArray(categories) ? categories : [categories];

  for (const category of categoryArray) {
    if (category && containsSportsKeywords(category)) {
      logger.debug(`Sports category found: "${category}"`);
      return true;
    }
  }

  // Check against known sports categories
  for (const category of categoryArray) {
    if (category && SPORTS_CATEGORIES.some(sportsCat =>
      category.toLowerCase().includes(sportsCat.toLowerCase())
    )) {
      logger.debug(`Known sports category found: "${category}"`);
      return true;
    }
  }

  return false;
}

/**
 * Check if tags contain sports-related content
 */
function containsSportsTags(tags: string[] | null | undefined): boolean {
  if (!tags || !Array.isArray(tags)) {
    return false;
  }

  for (const tag of tags) {
    if (tag && typeof tag === 'string') {
      // Check against known sports tags
      if (SPORTS_TAGS.some(sportsTag =>
        tag.toLowerCase().includes(sportsTag.toLowerCase())
      )) {
        logger.debug(`Sports tag found: "${tag}"`);
        return true;
      }

      // Check for sports keywords in tags
      if (containsSportsKeywords(tag)) {
        return true;
      }
    }
  }

  return false;
}

/**
 * Check if a slug indicates sports content
 */
function containsSportsSlug(slug: string | null | undefined): boolean {
  if (!slug || typeof slug !== 'string') {
    return false;
  }

  const normalizedSlug = slug.toLowerCase();

  // Sports indicators in slugs
  const sportsSlugPatterns = [
    'sport', 'sports', 'game', 'games', 'match', 'matches', 'team', 'teams',
    'nfl', 'nba', 'mlb', 'nhl', 'ufc', 'boxing', 'esports', 'gaming'
  ];

  for (const pattern of sportsSlugPatterns) {
    if (normalizedSlug.includes(pattern)) {
      logger.debug(`Sports slug pattern found: "${pattern}" in "${slug}"`);
      return true;
    }
  }

  return false;
}

/**
 * Advanced sports detection using pattern matching
 */
function isSportsByPattern(event: PolymarketEvent | GammaEvent): boolean {
  const title = event.title || '';
  const description = event.description || '';
  const question = (event as any).question || '';

  // Combine all text fields for analysis
  const combinedText = `${title} ${description} ${question}`.toLowerCase();

  // Pattern-based detection for common sports question formats
  const sportsQuestionPatterns = [
    // Will [team] win/beat/defeat [team]?
    /will\s+.+\s+(win|beat|defeat|score|cover)\s+.+/i,

    // Will [player] score/achieve [number]?
    /will\s+.+\s+(score|get|have|achieve)\s+\d+/i,

    // Over/under patterns
    /(over|under)\s+\d+/i,

    // Point spread patterns
    /\s*[-+]?\d+(\.\d+)?\s+(points|goals|runs)/i,

    // Specific sports references
    /(touchdown|field goal|home run|three-pointer|goal|assist)/i,

    // Time/score related
    /(quarter|half|inning|period|set|game)\s+\d+/i,
  ];

  for (const pattern of sportsQuestionPatterns) {
    if (pattern.test(combinedText)) {
      logger.debug(`Sports question pattern matched in: "${title}"`);
      return true;
    }
  }

  return false;
}

// =============================================================================
// Main Filter Function
// =============================================================================

/**
 * Comprehensive sports filter function
 * Returns true if the event should be filtered out (i.e., is sports-related)
 */
export function isSportsEvent(event: PolymarketEvent | GammaEvent): boolean {
  try {
    // Validate input before proceeding
    if (!event || typeof event !== 'object') {
      logger.warn('Invalid event provided to sports filter', { event });
      return false;
    }

    // Helper function to safely get event ID
    const getEventId = (): string | undefined => {
      return event?.id;
    };

    // Check title first (most reliable indicator)
    if (containsSportsKeywords(event.title)) {
      logger.info(`Sports event detected by title: "${event.title}"`, {
        eventId: getEventId(),
        reason: 'sports_keywords_in_title'
      });
      return true;
    }

    // Check description
    if (containsSportsKeywords(event.description)) {
      logger.info(`Sports event detected by description: "${event.description?.substring(0, 100)}..."`, {
        eventId: getEventId(),
        reason: 'sports_keywords_in_description'
      });
      return true;
    }

    // Check category field
    if (containsSportsCategory(event.category)) {
      logger.info(`Sports event detected by category`, {
        eventId: getEventId(),
        category: event.category,
        reason: 'sports_category'
      });
      return true;
    }

    // Check subcategory field (optional field, may not exist on all event types)
    const subcategory = (event as any).subcategory;
    if (subcategory && containsSportsCategory(subcategory)) {
      logger.info(`Sports event detected by subcategory`, {
        eventId: getEventId(),
        subcategory: subcategory,
        reason: 'sports_subcategory'
      });
      return true;
    }

    // Check sport field (if available)
    if ((event as any).sport && containsSportsKeywords((event as any).sport)) {
      logger.info(`Sports event detected by sport field`, {
        eventId: getEventId(),
        sport: (event as any).sport,
        reason: 'sport_field'
      });
      return true;
    }

    // Check tags - convert PolymarketTag[] to string[]
    const tagStrings = Array.isArray(event.tags)
      ? event.tags.map(tag => typeof tag === 'string' ? tag : (tag && tag.label ? tag.label : 'unknown'))
      : [];

    if (containsSportsTags(tagStrings)) {
      logger.info(`Sports event detected by tags`, {
        eventId: getEventId(),
        tags: tagStrings,
        reason: 'sports_tags'
      });
      return true;
    }

    // Check slug (if available)
    if (containsSportsSlug((event as any).slug)) {
      logger.info(`Sports event detected by slug`, {
        eventId: getEventId(),
        slug: (event as any).slug,
        reason: 'sports_slug'
      });
      return true;
    }

    // Advanced pattern detection
    if (isSportsByPattern(event)) {
      logger.info(`Sports event detected by pattern analysis`, {
        eventId: getEventId(),
        title: event.title,
        reason: 'sports_pattern'
      });
      return true;
    }

    // Not a sports event
    return false;

  } catch (error) {
    logger.error('Error in sports filter', error instanceof Error ? error : new Error(String(error)), {
      eventId: event?.id,
      title: event?.title
    });

    // If we can't determine, err on the side of caution and don't filter
    return false;
  }
}

/**
 * Filter events array to remove sports events
 */
export function filterSportsEvents(events: (PolymarketEvent | GammaEvent)[]): {
  filtered: (PolymarketEvent | GammaEvent)[];
  removed: (PolymarketEvent | GammaEvent)[];
  stats: {
    total: number;
    removed: number;
    kept: number;
  };
} {
  const filtered: (PolymarketEvent | GammaEvent)[] = [];
  const removed: (PolymarketEvent | GammaEvent)[] = [];

  for (const event of events) {
    if (isSportsEvent(event)) {
      removed.push(event);
    } else {
      filtered.push(event);
    }
  }

  const stats = {
    total: events.length,
    removed: removed.length,
    kept: filtered.length
  };

  logger.info('Sports filtering completed', {
    context: stats
  });

  return { filtered, removed, stats };
}

// =============================================================================
// Export
// =============================================================================

export default {
  isSportsEvent,
  filterSportsEvents,
  SPORTS_KEYWORDS,
  SPORTS_CATEGORIES,
  SPORTS_TAGS
};
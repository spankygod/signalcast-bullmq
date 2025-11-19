#!/usr/bin/env node

const fs = require('fs');
const path = require('path');

function fixImports(dir) {
  const files = fs.readdirSync(dir, { withFileTypes: true });

  files.forEach(file => {
    if (file.isDirectory()) {
      fixImports(path.join(dir, file.name));
    } else if (file.name.endsWith('.js')) {
      const filePath = path.join(dir, file.name);
      let content = fs.readFileSync(filePath, 'utf8');

      // Fix relative imports
      content = content.replace(
        /from\s+['"]((\.\.[^'"]*)|(\.[^'"]*))['"];?/g,
        (match, importPath) => {
          // Only add .js if it doesn't already have an extension
          if (!importPath.endsWith('.js') && !importPath.endsWith('.mjs')) {
            return match.replace(importPath, importPath + '.js');
          }
          return match;
        }
      );

      fs.writeFileSync(filePath, content);
    }
  });
}

// Fix imports in the dist directory
fixImports('dist');
console.log('✅ Fixed import paths for ES modules');
import { cpSync, rmSync } from 'node:fs';

// Rebuild the generated asset directories so removed scenarios disappear too.
rmSync('dist/lab/scenarios', { recursive: true, force: true });
rmSync('dist/lab/profiles', { recursive: true, force: true });
cpSync('src/lab/scenarios', 'dist/lab/scenarios', { recursive: true });
cpSync('src/lab/profiles', 'dist/lab/profiles', { recursive: true });

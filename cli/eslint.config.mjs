// @ts-check
import eslint from '@eslint/js';
import globals from 'globals';
import tseslint from 'typescript-eslint';
import { styleConfig } from '../eslint.style.mjs';

export default tseslint.config(
  eslint.configs.recommended,
  ...tseslint.configs.recommendedTypeChecked,
  styleConfig,
  {
    languageOptions: {
      globals: {
        ...globals.node,
        test: false,
      },
      sourceType: 'module',
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
  },
  {
    files: ['test/**/*.mjs'],
    extends: [tseslint.configs.disableTypeChecked],
  },
  {
    ignores: ['dist/**'],
  },
);

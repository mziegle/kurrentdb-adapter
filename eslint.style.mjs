const declarations = ['const', 'let', 'var'];
const controlFlow = ['if', 'for', 'while', 'do'];

/** @type {import('eslint').Rule.RuleModule} */
const multilineIf = {
  meta: {
    schema: [],
    messages: { inline: 'Put this if or else branch on multiple lines.' },
  },
  create(context) {
    return {
      'IfStatement > BlockStatement'(branch) {
        if (branch.loc.start.line === branch.loc.end.line) {
          context.report({ node: branch, messageId: 'inline' });
        }
      },
    };
  },
};

/** @type {import('eslint').Linter.Config} */
export const styleConfig = {
  plugins: { local: { rules: { 'multiline-if': multilineIf } } },
  rules: {
    complexity: ['warn', 20],
    curly: ['error', 'all'],
    'local/multiline-if': 'error',
    'padding-line-between-statements': [
      'error',
      { blankLine: 'always', prev: '*', next: 'return' },
      { blankLine: 'always', prev: declarations, next: '*' },
      { blankLine: 'any', prev: declarations, next: declarations },
      { blankLine: 'always', prev: '*', next: controlFlow },
      { blankLine: 'always', prev: controlFlow, next: '*' },
    ],
  },
};

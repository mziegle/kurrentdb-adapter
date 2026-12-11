const declarations = ['const', 'let', 'var'];
const blocks = ['block-like', 'if', 'for', 'while', 'do', 'function', 'class'];
const testModifiers = new Set([
  'concurrent',
  'each',
  'failing',
  'only',
  'skip',
  'todo',
]);

function isTestDeclaration(statement) {
  if (
    statement.type !== 'ExpressionStatement' ||
    statement.expression.type !== 'CallExpression'
  ) {
    return false;
  }

  let callee = statement.expression.callee;

  // Parameterized tests call the function returned by each().
  while (
    callee.type === 'CallExpression' ||
    callee.type === 'TaggedTemplateExpression' ||
    callee.type === 'MemberExpression'
  ) {
    if (callee.type === 'MemberExpression') {
      if (
        callee.computed ||
        callee.property.type !== 'Identifier' ||
        !testModifiers.has(callee.property.name)
      ) {
        return false;
      }

      callee = callee.object;
    } else {
      callee = callee.type === 'CallExpression' ? callee.callee : callee.tag;
    }
  }

  return (
    callee.type === 'Identifier' &&
    (callee.name === 'it' || callee.name === 'test')
  );
}

/** @type {import('eslint').Rule.RuleModule} */
const paddingAroundTests = {
  meta: {
    schema: [],
    fixable: 'whitespace',
    messages: { missing: 'Add a blank line around this test case.' },
  },
  create(context) {
    const source = context.sourceCode;
    const newline = source.text.includes('\r\n') ? '\r\n' : '\n';

    function check(statements) {
      for (let index = 1; index < statements.length; index += 1) {
        const previous = statements[index - 1];
        const next = statements[index];

        if (!isTestDeclaration(previous) && !isTestDeclaration(next)) {
          continue;
        }

        // A trailing comment stays attached to the preceding statement.
        const comments = source.getTokensBetween(previous, next, {
          includeComments: true,
        });
        const boundaries = [previous, ...comments, next];
        const hasBlankLine = boundaries.some(
          (token, position) =>
            position > 0 &&
            token.loc.start.line - boundaries[position - 1].loc.end.line > 1,
        );

        if (hasBlankLine) {
          continue;
        }

        const preceding =
          comments[0]?.loc.start.line === previous.loc.end.line
            ? comments[0]
            : previous;
        const following =
          preceding === previous
            ? (comments[0] ?? next)
            : (comments[1] ?? next);

        context.report({
          node: next,
          messageId: 'missing',
          fix: (fixer) =>
            fixer.insertTextAfter(
              preceding,
              newline.repeat(
                preceding.loc.end.line === following.loc.start.line ? 2 : 1,
              ),
            ),
        });
      }
    }

    return {
      Program: (node) => check(node.body),
      BlockStatement: (node) => check(node.body),
      SwitchCase: (node) => check(node.consequent),
    };
  },
};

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
  plugins: {
    local: {
      rules: {
        'multiline-if': multilineIf,
        'padding-around-tests': paddingAroundTests,
      },
    },
  },
  rules: {
    complexity: ['warn', 20],
    curly: ['error', 'all'],
    'lines-between-class-members': [
      'error',
      'always',
      { exceptAfterSingleLine: true },
    ],
    'local/multiline-if': 'error',
    'local/padding-around-tests': 'error',
    'padding-line-between-statements': [
      'error',
      { blankLine: 'always', prev: '*', next: 'return' },
      { blankLine: 'always', prev: declarations, next: '*' },
      { blankLine: 'any', prev: declarations, next: declarations },
      { blankLine: 'always', prev: '*', next: blocks },
      { blankLine: 'always', prev: blocks, next: '*' },
    ],
  },
};

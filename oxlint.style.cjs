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

module.exports = {
  rules: {
    'multiline-if': multilineIf,
    'padding-around-tests': paddingAroundTests,
    'no-octal': {
      create(context) {
        return {
          Literal(node) {
            if (typeof node.value === 'number' && /^0\d/u.test(node.raw)) {
              context.report({
                node,
                message:
                  'Use an explicit base for numbers with a leading zero.',
              });
            }
          },
        };
      },
    },
  },
};

const { writeFileSync } = require('node:fs');

module.exports = class MutationReporter {
  onRunComplete(_contexts, results) {
    // Keep counters and rendered failures. Raw matcher results can contain BigInts.
    const report = {
      numRuntimeErrorTestSuites: results.numRuntimeErrorTestSuites,
      numTotalTestSuites: results.numTotalTestSuites,
      numPassedTests: results.numPassedTests,
      numFailedTests: results.numFailedTests,
      failureMessage: results.testResults
        .map((suite) => suite.failureMessage)
        .filter(Boolean)
        .join('\n'),
    };

    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- The mutation runner supplies a report path in its private temporary directory.
    writeFileSync(process.env.MUTATION_TEST_REPORT, JSON.stringify(report));
  }
};

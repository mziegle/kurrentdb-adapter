import * as path from 'node:path';
import * as ts from 'typescript';

describe('adapter TypeScript project boundaries', () => {
  const root = path.resolve(__dirname, '..');

  function projectFiles(configName: string): string[] {
    const configPath = path.join(root, configName);
    const config = ts.readConfigFile(configPath, (file) =>
      ts.sys.readFile(file),
    );

    expect(config.error).toBeUndefined();

    const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, root);

    expect(parsed.errors).toEqual([]);

    return parsed.fileNames.map((file) =>
      path.relative(root, file).split(path.sep).join('/'),
    );
  }

  it('keeps adapter tests in the root project without including the CLI', () => {
    const files = projectFiles('tsconfig.json');

    expect(files).toContain('src/main.ts');
    expect(files).toContain('src/tsconfig-scope.spec.ts');
    expect(files).toContain('test/streams.e2e-spec.ts');
    expect(files.filter((file) => /^cli\//.test(file))).toEqual([]);
  });

  it('builds adapter sources without test or CLI roots', () => {
    const files = projectFiles('tsconfig.build.json');

    expect(files).toContain('src/main.ts');
    expect(files.filter((file) => /^(test|cli)\//.test(file))).toEqual([]);
    expect(files.some((file) => file.endsWith('.spec.ts'))).toBe(false);
  });
});

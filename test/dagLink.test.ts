import { describe, it, expect } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { dagLink, dagSource, existingScript, loadDagLinkScript, localLine, scriptPath, type DagLinkInput } from '../src/dagLink';

const input = (o: Partial<DagLinkInput> = {}): DagLinkInput => ({ name: 'orders', file: '/d/x.py', line: 1, alsoIn: [], nameFromFile: false, dagsRoots: ['/d'], host: 'https://airflow.example.com', ...o });

describe('dagLink', () => {
  it('uses the shown name without a script, or when the script returns nothing', () => {
    expect(dagLink(input())).toBe('https://airflow.example.com/dags/orders');
    expect(dagLink(input(), () => undefined)).toBe('https://airflow.example.com/dags/orders');
  });
  it('takes a DAG id or a full address from the script', () => {
    expect(dagLink(input(), () => 'orders_transformation')).toBe('https://airflow.example.com/dags/orders_transformation');
    expect(dagLink(input({ host: '' }), () => 'https://other.example.com/x')).toBe('https://other.example.com/x');
    expect(dagLink(input({ host: '' }), () => 'abc')).toBeUndefined();
    expect(() => dagLink(input(), () => 5)).toThrow();
  });
  it('resolves ~ and workspace-relative paths', () => {
    expect(scriptPath('~/a.js', '/w', '/h')).toBe(path.join('/h', 'a.js'));
    expect(scriptPath('.vscode/a.js', '/w')).toBe(path.join('/w', '.vscode/a.js'));
    expect(scriptPath('/abs/a.js', '/w')).toBe('/abs/a.js');
  });
});

describe('the example script', () => {
  const script = loadDagLinkScript(path.resolve(__dirname, '../examples/dag-link.example.js'));
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'daglink-'));
  const put = (f: string, text = '') => { fs.mkdirSync(path.dirname(path.join(root, f)), { recursive: true }); fs.writeFileSync(path.join(root, f), text); return path.join(root, f); };
  put('generated/orders_transformation.py');
  const tasks = put('sales_report/constants/tasks.py');
  put('sales_report/sales_report_dag.py', 'from sales_report.constants.tasks import TASKS\n');
  const at = (name: string, file: string) => dagLink(input({ name, file, dagsRoots: [root] }), script)!.replace('https://airflow.example.com', '');

  it('covers generated, prefixed, task-list and unknown names', () => {
    expect(at('orders', put('configs/core.py'))).toBe('/dags/orders_transformation');
    expect(at('hourly', put('shop_jobs.py'))).toBe('/dags/dbt_hourly');
    expect(at('daily_totals', tasks)).toBe('/dags/sales_report_dag');
    expect(at('mystery', put('configs/other.py'))).toBe('/dags?search=mystery&name_pattern=mystery');
    expect(at('plain', put('plain.py'))).toBe('/dags/plain');
  });
});

describe('dagSource', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dagsrc-'));
  const mine = path.join(dir, 'a.py');
  fs.writeFileSync(mine, '# mine\n\nname="orders"\n');

  it('finds the line that mentions the name', () => {
    expect(localLine('x\nname="a"\ny\nname="a"', 'a', 4)).toBe(4);
    expect(localLine('x\ny', 'a', 40)).toBe(2);
  });
  it('opens the script\'s file, or nothing, and rejects a bad answer', () => {
    expect(dagSource('orders', '/cache/dags/a.py', 1, ['/cache/dags'], (i) => path.join(dir, i.relativePath))).toEqual({ file: mine, line: 3 });
    expect(dagSource('orders', '/cache/dags/a.py', 1, ['/cache/dags'], () => ({ file: mine, line: 2 }))).toEqual({ file: mine, line: 2 });
    expect(dagSource('orders', '/cache/dags/a.py', 1, ['/cache/dags'], () => undefined)).toBeUndefined();
    expect(() => dagSource('orders', '/cache/dags/a.py', 1, [], () => '/nope.py')).toThrow(/does not exist/);
    expect(() => dagSource('orders', '/cache/dags/a.py', 1, [], () => 3)).toThrow();
  });
});

describe('existingScript', () => {
  it('falls back to the default when the setting is empty or the file is missing', () => {
    expect(existingScript('', undefined)).toBeUndefined();
    expect(existingScript(undefined, undefined)).toBeUndefined();
    expect(existingScript('~/no-such-script.js', undefined)).toBeUndefined();
    expect(existingScript('examples/dag-link.example.js', path.resolve(__dirname, '..'))).toBe(path.resolve(__dirname, '../examples/dag-link.example.js'));
  });
});

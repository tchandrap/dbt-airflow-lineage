// Example DAG link script for dbt airflow lineage ("dbtAirflow.dagLinkScript").
// Copy it, keep the rules that match how your project builds DAG names, and delete the rest.
//
// Input:  { name, file, line, alsoIn, nameFromFile, dagsRoots, host }
// Return: a DAG id, a full http(s) address, or nothing (the shown name is used).
const fs = require('fs');
const path = require('path');

module.exports = function dagLink({ name, file, dagsRoots, host }) {
  const root = dagsRoots.find((r) => file.startsWith(r + path.sep)) || path.dirname(file);
  const rel = path.relative(root, file).split(path.sep).join('/');

  // 1. DAG files are generated from a config entry: generated/<name>_transformation.py is the DAG "<name>_transformation".
  for (const suffix of ['_transformation', '_tests', '']) {
    if (fs.existsSync(path.join(root, 'generated', `${name}${suffix}.py`))) return `${name}${suffix}`;
  }

  // 2. One file builds several DAGs with a prefix, for example dag_id = f"dbt_{suffix}" in shop_jobs.py.
  if (rel === 'shop_jobs.py') return `dbt_${name}`;

  // 3. The name is a task in <report>/constants/tasks.py: the DAG is the file in <report>/ that imports it.
  if (path.basename(path.dirname(file)) === 'constants') {
    const folder = path.dirname(path.dirname(file));
    const importLine = new RegExp(`constants\\.${path.basename(file, '.py')}\\b`);
    const dag = fs.readdirSync(folder).find((f) => f.endsWith('.py') && importLine.test(fs.readFileSync(path.join(folder, f), 'utf8')));
    if (dag) return path.basename(dag, '.py');
  }

  // 4. Not sure for a config file: open the DAG list searching for the name instead of a wrong page.
  if (rel.startsWith('configs/') && host) {
    const q = encodeURIComponent(name);
    return `${host.replace(/\/+$/, '')}/dags?search=${q}&name_pattern=${q}`;
  }
  return undefined;
};

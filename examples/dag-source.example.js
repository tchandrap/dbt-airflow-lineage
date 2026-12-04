// Example DAG source script for dbt airflow lineage ("dbtAirflow.dagSourceScript").
// Makes "View code" open your own checkout instead of the downloaded copy.
//
// Input:  { name, file, line, relativePath, dagsRoots }
// Return: a file path, { file, line }, or nothing (the file that was read is opened).
const fs = require('fs');
const os = require('os');
const path = require('path');

// Folders that have the same layout as the scanned DAG folder. The first one that has the file wins.
const CHECKOUTS = [
  path.join(os.homedir(), 'code', 'airflow-dags', 'dags'),
  path.join(os.homedir(), 'code', 'airflow-common', 'dags'),
];

module.exports = function dagSource({ relativePath }) {
  return CHECKOUTS.map((dir) => path.join(dir, relativePath)).find((f) => fs.existsSync(f));
};
